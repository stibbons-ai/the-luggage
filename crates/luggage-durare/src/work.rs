use std::{
    collections::BTreeSet,
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

use durare::{DurableContext, Error};
use luggage_application::{
    EmbedError, Extraction, ExtractionStore, IndexBatch, IndexCursor, IndexError, Indexing,
    MemoryExtractor, RevisionAttempt, SemanticStore, SemanticStoreError,
};
use luggage_domain::{DomainError, EffectStatus, ErrorCode, JobId, Retryability, RevisionId};
use tokio::{sync::Semaphore, task::spawn_blocking, time::sleep};
use tokio_util::sync::CancellationToken;

use super::{
    InvalidAttempt, Log, REVISIONS, SEMANTIC, SemanticPeers, failed, next_delay,
    parse_revision_attempt, revision_options, semantic_options,
};

type SemanticDiagnostics = BTreeSet<(
    &'static str,
    &'static str,
    &'static str,
    &'static str,
    Option<i32>,
)>;
const MAX_CONSECUTIVE_REFUSALS: u8 = 8;

pub(super) struct Work<S, E> {
    pub store: Arc<S>,
    pub extractor: E,
    pub abandoned: CancellationToken,
    pub stop: CancellationToken,
    pub reconciled: CancellationToken,
    pub log: Log,
    pub jobs: Semaphore,
    pub extraction: Semaphore,
    pub semantic: Semaphore,
    pub evaluated_losses: AtomicU64,
    pub peers: Weak<SemanticPeers>,
}

impl<S, E> Work<S, E>
where
    S: ExtractionStore + SemanticStore + Send + Sync + 'static,
    E: MemoryExtractor + Send + Sync + 'static,
{
    pub async fn job(self: Arc<Self>, ctx: DurableContext, input: String) -> durare::Result<()> {
        let result = async {
            let job = Arc::new(JobId::new(input).ok_or_else(|| Error::app("invalid job id"))?);
            // Launch recovery can run a job outside its native queue.
            let slot = tokio::select! {
                biased;
                _ = self.stop.cancelled() => return Err(stopped(&ctx)),
                slot = self.jobs.acquire() => slot.expect("job slot is never closed"),
            };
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
            drop(slot);
            for id in revisions {
                ctx.start_workflow::<_, ()>(
                    REVISIONS,
                    id.get(),
                    revision_options(RevisionAttempt::first(id)),
                )
                .await?;
            }
            Ok(())
        }
        .await;
        self.conclude(&ctx, result)
    }

    pub async fn revision(self: Arc<Self>, ctx: DurableContext, input: i64) -> durare::Result<()> {
        let result = async {
            let attempt = revision_attempt(&ctx, input)?;
            let id = attempt.id;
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
                    move || Extraction::new(work.store.as_ref(), &work.extractor).run(attempt)
                }).await?.is_err() {
                    self.retry(&ctx, Some((id, "fail_revision")), {
                        let work = self.clone();
                        move || work.store.fail_revision(attempt).map_err(DomainError::from)
                    }).await?.map_err(|_| Error::app("revision failure could not be recorded"))?;
                }
                Ok(())
            }).await?;
            ctx.start_workflow::<_, ()>(SEMANTIC, id.get(), semantic_options(attempt)).await?;
            Ok(())
        }.await;
        self.conclude(&ctx, result)
    }

    pub async fn semantic(self: Arc<Self>, ctx: DurableContext, input: i64) -> durare::Result<()> {
        let result = async {
            let attempt = revision_attempt(&ctx, input)?;
            let id = attempt.id;
            ctx.step("index-revision", || async {
                // Reconciliation can schedule work; defer peer calls until it finishes.
                tokio::select! {
                    biased;
                    _ = self.stop.cancelled() => return Err(stopped(&ctx)),
                    _ = self.reconciled.cancelled() => (),
                }
                // A recovered run can enter without a queue, just like extraction.
                let _slot = tokio::select! {
                    biased;
                    _ = self.stop.cancelled() => return Err(stopped(&ctx)),
                    slot = self.semantic.acquire() => slot.expect("semantic slots are never closed"),
                };
                let mut seen = BTreeSet::new();
                let pending = self.semantic_retry(&ctx, id, &mut seen, {
                    let work = self.clone();
                    move |_| {
                        let pending = work.store.semantic_is_pending(id).map_err(|error| (error.into(), 0))?;
                        if !pending {
                            return Ok(false);
                        }
                        work.store.revision_retries(id)
                            .map(|retries| retries == attempt.retries)
                            .map_err(|error| (SemanticStoreError::from(error).into(), 0))
                    }
                }).await?;
                if !pending {
                    return Ok(());
                }
                let mut cursor = IndexCursor::default();
                let refused = loop {
                    let batch = self.semantic_retry(&ctx, id, &mut seen, {
                        let work = self.clone();
                        move |refusals| {
                            // Upgrade only here: the last blocking-client drop must not run on Tokio.
                            let peers = work.peers.upgrade().ok_or_else(|| (failed("semantic_peers_dropped"), 0))?;
                            match Indexing::new(
                                work.store.as_ref(),
                                peers.embedder.as_ref(),
                                peers.vectors.as_ref(),
                                peers.model,
                            )
                            .index_batch(id, cursor, |losses| work.observe_losses(id, losses))
                            {
                                Ok(batch) => Ok(Ok(batch)),
                                Err(IndexError::Embed(EmbedError::Unsplittable)) => Ok(Err(EmbedError::Unsplittable)),
                                Err(IndexError::Embed(error @ (EmbedError::InputRefused | EmbedError::ContextLimit))) => {
                                    if refusals + 1 == MAX_CONSECUTIVE_REFUSALS {
                                        Ok(Err(error))
                                    } else {
                                        Err((error.into(), refusals + 1))
                                    }
                                }
                                Err(error) => Err((error.into(), 0)),
                            }
                        }
                    })
                    .await?;
                    match batch {
                        Ok(IndexBatch::More(next)) => cursor = next,
                        Ok(IndexBatch::Done) => break false,
                        Err(error) => {
                            let mut error = DomainError::from(error);
                            error.retryability = Retryability::Permanent;
                            self.log_semantic(id, &mut seen, error);
                            break true;
                        }
                    }
                };
                self.semantic_retry(&ctx, id, &mut seen, {
                    let work = self.clone();
                    move |_| {
                        if refused {
                            work.store.mark_semantic_failed(attempt)
                        } else {
                            work.store.mark_semantic_ready(attempt)
                        }
                        .map_err(|error| (error.into(), 0))
                    }
                })
                .await
            })
            .await
        }
        .await;
        self.conclude(&ctx, result)
    }

    async fn semantic_retry<T: Send + 'static>(
        &self,
        ctx: &DurableContext,
        id: RevisionId,
        seen: &mut SemanticDiagnostics,
        attempt: impl Fn(u8) -> Result<T, (DomainError, u8)> + Clone + Send + 'static,
    ) -> durare::Result<T> {
        let mut delay = Duration::from_millis(50);
        let mut refusals = 0;
        loop {
            if self.stop.is_cancelled() {
                return Err(stopped(ctx));
            }
            let attempt = attempt.clone();
            let task = spawn_blocking(move || attempt(refusals));
            let result = tokio::select! {
                biased;
                _ = self.stop.cancelled() => return Err(stopped(ctx)),
                result = task => result.unwrap_or_else(|_| Err((DomainError::new(
                    ErrorCode::Internal, "semantic", "workflow_blocking_task_failed",
                    Retryability::Retryable, EffectStatus::Unknown,
                ), 0))),
            };
            match result {
                Ok(value) => return Ok(value),
                Err((error, streak)) => {
                    refusals = streak;
                    self.log_semantic(id, seen, error);
                }
            }
            // Reset the backoff for each batch; retry the same cursor until it confirms.
            tokio::select! {
                _ = self.stop.cancelled() => return Err(stopped(ctx)),
                _ = sleep(delay) => delay = semantic_delay(delay),
            }
        }
    }

    fn observe_losses(&self, id: RevisionId, losses: u64) -> Result<(), SemanticStoreError> {
        if losses > self.evaluated_losses.load(Relaxed) {
            let has_ready = self.store.has_ready_memories()?;
            if self.evaluated_losses.fetch_max(losses, Relaxed) < losses && has_ready {
                self.report_semantic(
                    id,
                    DomainError::new(
                        ErrorCode::VectorStoreFailed,
                        "vector_missing",
                        "vector_collection_missing",
                        Retryability::Retryable,
                        EffectStatus::NotApplied,
                    ),
                );
            }
        }
        Ok(())
    }

    fn log_semantic(&self, id: RevisionId, seen: &mut SemanticDiagnostics, error: DomainError) {
        if seen.insert((
            error.operation,
            error.cause,
            error.effect.as_str(),
            error.retryability.as_str(),
            error.diagnostic_code,
        )) {
            self.report_semantic(id, error);
        }
    }

    fn report_semantic(&self, id: RevisionId, mut error: DomainError) {
        error.revision_id = Some(id);
        (self.log)(&error);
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
        let mut seen = BTreeSet::new();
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
            if seen.insert((error.cause, error.diagnostic_code)) {
                (self.log)(&error);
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

pub(super) fn semantic_delay(delay: Duration) -> Duration {
    (delay * 2).min(Duration::from_secs(30))
}

fn revision_attempt(ctx: &DurableContext, input: i64) -> durare::Result<RevisionAttempt> {
    let id = RevisionId::new(input).ok_or_else(|| Error::app("invalid revision id"))?;
    match parse_revision_attempt(ctx.workflow_id()) {
        Ok(attempt) if attempt.id == id => Ok(attempt),
        Err(InvalidAttempt::Retries(_)) => Err(Error::app("invalid revision retry count")),
        _ => Err(Error::app("invalid revision id")),
    }
}

fn stopped(ctx: &DurableContext) -> Error {
    // Leave the checkpoint unrecorded; startup can resume a cancelled run.
    Error::Cancelled(ctx.workflow_id().to_owned())
}
