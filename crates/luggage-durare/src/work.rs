use std::{sync::Arc, time::Duration};

use durare::{DurableContext, Error};
use luggage_application::{Extraction, ExtractionStore, MemoryExtractor};
use luggage_domain::{DomainError, EffectStatus, ErrorCode, JobId, Retryability, RevisionId};
use tokio::{sync::Semaphore, task::spawn_blocking, time::sleep};
use tokio_util::sync::CancellationToken;

use super::{Log, REVISIONS, next_delay, revision_options};

pub(super) struct Work<S, E> {
    pub store: Arc<S>,
    pub extractor: E,
    pub abandoned: CancellationToken,
    pub stop: CancellationToken,
    pub log: Log,
    pub extraction: Semaphore,
}

impl<S, E> Work<S, E>
where
    S: ExtractionStore + Send + Sync + 'static,
    E: MemoryExtractor + Send + Sync + 'static,
{
    pub async fn job(self: Arc<Self>, ctx: DurableContext, input: String) -> durare::Result<()> {
        let result = async {
            let job = Arc::new(JobId::new(input).ok_or_else(|| Error::app("invalid job id"))?);
            let revisions = self
                .retry(&ctx, None, {
                    let work = self.clone();
                    move || {
                        let mut error = match work.store.job_revisions(&job) {
                            Ok(revisions) => return Ok(revisions),
                            Err(error) => DomainError::from(error),
                        };
                        error.job_id = Some((*job).clone());
                        Err(error)
                    }
                })
                .await?
                .map_err(|_| Error::app("job revisions read failed"))?;
            for id in revisions {
                ctx.start_workflow::<_, ()>(REVISIONS, id.get(), revision_options(id))
                    .await?;
            }
            Ok(())
        }
        .await;
        self.conclude(&ctx, result)
    }

    pub async fn revision(self: Arc<Self>, ctx: DurableContext, input: i64) -> durare::Result<()> {
        let result = async {
            let id = RevisionId::new(input).ok_or_else(|| Error::app("invalid revision id"))?;
            ctx.step("extract-revision", || async {
                // A restart between the two native resume writes can recover a cancelled
                // workflow without a queue. Keep the extraction bound there as well.
                let _slot = tokio::select! {
                    biased;
                    _ = self.stop.cancelled() => return Err(stopped(&ctx)),
                    slot = self.extraction.acquire() => slot.expect("extraction slots are never closed"),
                };
                if self.retry(&ctx, Some((id, "extract")), {
                    let work = self.clone();
                    move || Extraction::new(work.store.as_ref(), &work.extractor).run(id)
                }).await?.is_err() {
                    self.retry(&ctx, Some((id, "fail_revision")), {
                        let work = self.clone();
                        move || work.store.fail_revision(id).map_err(DomainError::from)
                    }).await?.map_err(|_| Error::app("revision failure could not be recorded"))?;
                }
                Ok(())
            }).await
        }.await;
        self.conclude(&ctx, result)
    }

    fn conclude(&self, ctx: &DurableContext, result: durare::Result<()>) -> durare::Result<()> {
        if let Err(error) = &result {
            match error {
                Error::RecoveryRequired(_)
                | Error::ObservationFailed(_)
                | Error::WorkflowConflict(_) => (),
                Error::Cancelled(id) if id == ctx.workflow_id() => (),
                _ => self.abandoned.cancel(),
            }
        }
        result
    }

    async fn retry<T: Send + 'static>(
        &self,
        ctx: &DurableContext,
        revision: Option<(RevisionId, &'static str)>,
        attempt: impl Fn() -> Result<T, DomainError> + Clone + Send + 'static,
    ) -> durare::Result<Result<T, DomainError>> {
        let mut last = None;
        let mut delay = Duration::from_millis(50);
        loop {
            if self.stop.is_cancelled() {
                return Err(stopped(ctx));
            }
            let task = spawn_blocking(attempt.clone());
            let result = tokio::select! {
                biased;
                _ = self.stop.cancelled() => return Err(stopped(ctx)),
                result = task => result.unwrap_or_else(|_| Err(DomainError::new(
                    ErrorCode::Internal, "extract", "workflow_blocking_task_failed",
                    Retryability::Permanent, EffectStatus::Unknown,
                ))),
            };
            let Err(mut error) = result else {
                return Ok(result);
            };
            if let Some((id, operation)) = revision {
                error.revision_id = Some(id);
                error.operation = operation;
            }
            let cause = (error.cause, error.diagnostic_code);
            if last != Some(cause) {
                (self.log)(&error);
                last = Some(cause);
            }
            if error.retryability == Retryability::Permanent {
                return Ok(Err(error));
            }
            tokio::select! {
                _ = self.stop.cancelled() => return Err(stopped(ctx)),
                _ = sleep(delay) => delay = next_delay(delay),
            }
        }
    }
}

fn stopped(ctx: &DurableContext) -> Error {
    // Leave the checkpoint unrecorded; startup can resume a cancelled run.
    Error::Cancelled(ctx.workflow_id().to_owned())
}
