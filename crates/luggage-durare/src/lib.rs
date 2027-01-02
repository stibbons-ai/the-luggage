mod events;
#[cfg(test)]
mod tests;
mod work;

pub use events::EngineEvents;

use std::{
    collections::BTreeSet,
    os::unix::fs::MetadataExt,
    panic::{AssertUnwindSafe, catch_unwind},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use durare::{
    DurableEngine, Error, STATUS_CANCELLED, STATUS_DELAYED, STATUS_ENQUEUED, STATUS_ERROR,
    STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED, STATUS_PENDING, STATUS_SUCCESS, SqliteProvider,
    StateProvider, WorkflowOptions, WorkflowQueue,
};
use luggage_application::{
    ExtractionStore, MemoryExtractor, RevisionAttempt, SemanticPeers, SemanticStore, WorkflowStart,
};
use luggage_domain::{DomainError, EffectStatus, ErrorCode, JobId, Retryability, RevisionId};
use sqlx::{
    Connection, Executor, SqlitePool,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions},
};
use tokio::{
    runtime::{Handle, Runtime},
    task::{JoinHandle, spawn_blocking},
    time::{Instant, sleep, timeout, timeout_at},
};
use tokio_util::sync::CancellationToken;

const VERSION: &str = "luggage-v1";
const EXECUTOR: &str = "local";
// Bound launch, the pending scan and each repair separately, not the whole backlog.
// Launch includes checking all stored workflow history, so that scan grows with the vault.
const STARTUP_DEADLINE: Duration = Duration::from_secs(30);
const HEALTH_INTERVAL: Duration = if cfg!(test) {
    Duration::from_millis(25)
} else {
    Duration::from_secs(5)
};
const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(1);
const JOBS: &str = "jobs";
const REVISIONS: &str = "extraction";
const SEMANTIC: &str = "semantic";

/// Receives each distinct failure once, not once per attempt.
type Log = Arc<dyn Fn(&DomainError) + Send + Sync>;

fn failed(cause: &'static str) -> DomainError {
    DomainError::new(
        ErrorCode::Internal,
        "serve",
        cause,
        Retryability::Permanent,
        EffectStatus::Unknown,
    )
}

fn engine_failed(cause: &'static str) -> impl Fn(Error) -> DomainError {
    move |error| {
        let mut failure = failed(cause);
        failure.diagnostic_code = sqlite_code(&error);
        failure
    }
}

fn sqlite_code(error: &Error) -> Option<i32> {
    match error {
        Error::RecoveryRequired(error) | Error::ObservationFailed(error) => sqlite_code(error),
        Error::Db(sqlx::Error::Database(error)) => error.code()?.parse().ok(),
        _ => None,
    }
}

fn job_options(id: &JobId) -> WorkflowOptions {
    WorkflowOptions::with_id(format!("job-{}", id.as_str())).queue(JOBS)
}

fn revision_options(attempt: RevisionAttempt) -> WorkflowOptions {
    WorkflowOptions::with_id(attempt_id("revision", attempt)).queue(REVISIONS)
}

fn semantic_options(attempt: RevisionAttempt) -> WorkflowOptions {
    WorkflowOptions::with_id(attempt_id("semantic", attempt)).queue(SEMANTIC)
}

fn attempt_id(prefix: &str, attempt: RevisionAttempt) -> String {
    let id = attempt.id.get();
    match attempt.retries {
        0 => format!("{prefix}-{id}"),
        k => format!("{prefix}-{id}-retry-{k}"),
    }
}

enum InvalidAttempt {
    Revision,
    Retries(RevisionId),
}

fn parse_revision_attempt(workflow_id: &str) -> Result<RevisionAttempt, InvalidAttempt> {
    let (prefix, identity) = workflow_id
        .split_once('-')
        .ok_or(InvalidAttempt::Revision)?;
    if !matches!(prefix, "revision" | "semantic") {
        return Err(InvalidAttempt::Revision);
    }
    let (id, suffix) = identity
        .split_once('-')
        .map_or((identity, None), |(id, suffix)| (id, Some(suffix)));
    let id = id
        .parse()
        .ok()
        .filter(|_| matches!(id.as_bytes().first(), Some(b'1'..=b'9')))
        .and_then(RevisionId::new)
        .ok_or(InvalidAttempt::Revision)?;
    let retries = match suffix {
        None => 0,
        Some(suffix) => suffix
            .strip_prefix("retry-")
            .and_then(|k| k.parse().ok())
            .ok_or(InvalidAttempt::Retries(id))?,
    };
    let attempt = RevisionAttempt { id, retries };
    if attempt_id(prefix, attempt) != workflow_id {
        return Err(InvalidAttempt::Retries(id));
    }
    Ok(attempt)
}

struct EngineRuntime(Option<Runtime>, CancellationToken);

impl Drop for EngineRuntime {
    fn drop(&mut self) {
        self.1.cancel();
        if let Some(runtime) = self.0.take() {
            // Tokio cannot interrupt a running blocking call. Process exit is the write barrier.
            runtime.shutdown_background();
        }
    }
}

pub struct Workflows {
    runtime: EngineRuntime,
    start: Start,
    health: JoinHandle<()>,
}

#[derive(Clone)]
pub struct Start(Arc<Scheduler>);

struct Scheduler {
    handle: Handle,
    engine: DurableEngine,
    stop: CancellationToken,
    abandoned: CancellationToken,
    starting: Mutex<BTreeSet<String>>,
    log: Log,
}

impl WorkflowStart for Start {
    fn start_job(&self, job: &JobId) {
        self.schedule(job, std::iter::once(None));
    }

    fn start_retries(&self, job: &JobId, attempts: Vec<RevisionAttempt>) {
        if !attempts.is_empty() {
            self.schedule(job, attempts.into_iter().map(Some));
        }
    }
}

impl Start {
    fn schedule(
        &self,
        job: &JobId,
        attempts: impl Iterator<Item = Option<RevisionAttempt>> + Send + 'static,
    ) {
        let start = self.0.clone();
        let job = job.clone();
        let abandoned = start.abandoned.clone();
        let task = self.0.handle.spawn(async move {
            for attempt in attempts {
                if start.stop.is_cancelled() {
                    break;
                }
                let options = attempt.map_or_else(|| job_options(&job), revision_options);
                start
                    .start_one(&job, attempt.map(|attempt| attempt.id), options)
                    .await;
            }
        });
        self.0.handle.spawn(async move {
            if task.await.is_err_and(|error| error.is_panic()) {
                abandoned.cancel();
            }
        });
    }
}

struct Starting<'a>(&'a Mutex<BTreeSet<String>>, &'a str);

impl Drop for Starting<'_> {
    fn drop(&mut self) {
        self.0.lock().unwrap().remove(self.1);
    }
}

impl Scheduler {
    async fn start_one(&self, job: &JobId, revision: Option<RevisionId>, options: WorkflowOptions) {
        let id = options.workflow_id.as_ref().unwrap();
        if !self.starting.lock().unwrap().insert(id.clone()) {
            return;
        }
        let _starting = Starting(&self.starting, id);
        let mut delay = Duration::from_millis(50);
        let mut seen = BTreeSet::new();
        loop {
            let attempt = async {
                if let Some(revision) = revision {
                    self.engine
                        .start::<_, ()>(REVISIONS, revision.get(), options.clone())
                        .await
                } else {
                    self.engine
                        .start::<_, ()>(JOBS, job.as_str(), options.clone())
                        .await
                }
            };
            let error = tokio::select! {
                biased;
                _ = self.stop.cancelled() => break,
                result = attempt => match result {
                    Ok(_) => break,
                    Err(error) => error,
                },
            };
            let code = sqlite_code(&error);
            if seen.insert(code) {
                let mut failure = DomainError::new(
                    ErrorCode::StorageFailed,
                    "schedule",
                    "workflow_start_failed",
                    Retryability::Retryable,
                    EffectStatus::Unknown,
                );
                failure.job_id = Some(job.clone());
                failure.revision_id = revision;
                failure.diagnostic_code = code;
                (self.log)(&failure);
            }
            tokio::select! {
                _ = self.stop.cancelled() => break,
                _ = sleep(delay) => delay = next_delay(delay),
            }
        }
    }
}

fn next_delay(delay: Duration) -> Duration {
    (delay * 2).min(Duration::from_secs(2))
}

impl Workflows {
    /// Launch against an already verified vault and reconcile before exposing the start port.
    pub async fn launch<S, E>(
        vault: (PathBuf, (u64, u64)),
        store: Arc<S>,
        extractor: E,
        peers: &Arc<SemanticPeers>,
        abandoned: CancellationToken,
        log: impl Fn(&DomainError) + Send + Sync + 'static,
    ) -> Result<Self, DomainError>
    where
        S: ExtractionStore + SemanticStore + Send + Sync + 'static,
        E: MemoryExtractor + Send + Sync + 'static,
    {
        for (variable, pinned) in [("DBOS__APPVERSION", VERSION), ("DBOS__VMID", EXECUTOR)] {
            if std::env::var_os(variable).is_some_and(|value| !value.is_empty() && value != pinned)
            {
                return Err(failed("workflow_identity_changed"));
            }
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .thread_name("luggage-durare")
            .worker_threads(2)
            // Two semantic calls, two extractions, one job read, one reconciliation read.
            .max_blocking_threads(6)
            .enable_all()
            .build()
            .map_err(|_| failed("workflow_runtime_unavailable"))?;
        let handle = runtime.handle().clone();
        let stop = CancellationToken::new();
        let runtime = EngineRuntime(Some(runtime), stop.clone());
        let log: Log = Arc::new(log);
        let work = Arc::new(work::Work {
            store,
            extractor,
            abandoned: abandoned.clone(),
            stop: stop.clone(),
            reconciled: CancellationToken::new(),
            log: log.clone(),
            jobs: tokio::sync::Semaphore::new(1),
            extraction: tokio::sync::Semaphore::new(2),
            semantic: tokio::sync::Semaphore::new(2),
            evaluated_losses: Default::default(),
            peers: Arc::downgrade(peers),
        });
        let launch = handle.spawn(async move {
            let (engine, provider) = startup_bound(Instant::now() + STARTUP_DEADLINE, async {
                let (path, identity) = vault;
                let pool = open_pool(&path, identity, 5)
                    .await
                    .map_err(|error| engine_failed("workflow_pool_failed")(error.into()))?;
                let provider = Arc::new(SqliteProvider::from_pool(pool.clone()));
                let mut builder = DurableEngine::builder(provider.clone());
                let jobs = work.clone();
                let extraction = work.clone();
                let semantic = work.clone();
                builder
                    .app_version(VERSION)
                    .executor_id(EXECUTOR)
                    .recover_on_launch(true)
                    .max_recovery_attempts(i32::MAX)
                    .register(JOBS, move |ctx, job: String| jobs.clone().job(ctx, job))
                    .register(REVISIONS, move |ctx, id: i64| {
                        extraction.clone().revision(ctx, id)
                    })
                    .register(SEMANTIC, move |ctx, id: i64| {
                        semantic.clone().semantic(ctx, id)
                    });
                for (name, workers) in [(JOBS, 1), (REVISIONS, 2), (SEMANTIC, 2)] {
                    builder.register_queue(
                        WorkflowQueue::new(name)
                            .worker_concurrency(workers)
                            // Include claims left by the previous process until Durare requeues them.
                            .global_concurrency(workers as i64)
                            .base_polling_interval(Duration::from_millis(100))
                            .max_polling_interval(Duration::from_secs(1)),
                    );
                }
                let engine = builder
                    .build()
                    .await
                    .map_err(engine_failed("workflow_build_failed"))?;
                if engine.app_version() != VERSION || engine.executor_id() != EXECUTOR {
                    return Err(failed("workflow_identity_changed"));
                }
                check_identity(&pool, &work.store).await?;
                engine
                    .launch()
                    .await
                    .map_err(engine_failed("workflow_launch_failed"))?;
                Ok((engine, provider))
            })
            .await?;
            reconcile(&engine, provider.as_ref(), &work.store, STARTUP_DEADLINE).await?;
            work.reconciled.cancel();
            Ok::<_, DomainError>(engine)
        });
        let engine = launch
            .await
            .map_err(|_| failed("workflow_startup_task_failed"))??;
        let scheduler = Arc::new(Scheduler {
            handle,
            stop,
            abandoned,
            engine,
            starting: Mutex::default(),
            log,
        });
        let health = scheduler.handle.spawn(watch_dispatch(scheduler.clone()));
        Ok(Self {
            runtime,
            health,
            start: Start(scheduler),
        })
    }

    pub fn start_port(&self) -> Start {
        self.start.clone()
    }

    pub async fn shutdown(self) {
        let start = self.start.0.clone();
        start.stop.cancel();
        let health = self.health;
        let shutdown = self.start.0.handle.spawn(async move {
            let _ = health.await;
            let _ = start.engine.shutdown(SHUTDOWN_DEADLINE).await;
        });
        let _ = timeout(SHUTDOWN_DEADLINE, shutdown).await;
        drop(self.runtime);
    }
}

async fn watch_dispatch(scheduler: Arc<Scheduler>) {
    // Observe native dispatch health only; never discover or dispatch work.
    let watch = async {
        loop {
            sleep(HEALTH_INTERVAL).await;
            if scheduler.engine.health().await.dispatch.is_some() {
                scheduler.abandoned.cancel();
                break;
            }
        }
    };
    tokio::select! {
        biased;
        _ = scheduler.stop.cancelled() => (),
        _ = watch => (),
    }
}

async fn startup_bound<T>(
    deadline: Instant,
    operation: impl Future<Output = Result<T, DomainError>>,
) -> Result<T, DomainError> {
    timeout_at(deadline, operation)
        .await
        .map_err(|_| failed("workflow_startup_deadline"))?
}

// Check before Durare can claim or checkpoint any stored workflow.
async fn check_identity<S: ExtractionStore + SemanticStore + Send + Sync + 'static>(
    pool: &SqlitePool,
    store: &Arc<S>,
) -> Result<(), DomainError> {
    const PAGE: i64 = 128;
    let sql_error =
        |error: sqlx::Error| engine_failed("workflow_reconciliation_failed")(error.into());
    let missing_id: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM workflow_status WHERE workflow_uuid IS NULL)",
    )
    .fetch_one(pool)
    .await
    .map_err(sql_error)?;
    if missing_id {
        return Err(failed("workflow_identity_incompatible"));
    }
    let mut after = None;
    loop {
        // Bound memory independently of the size of the workflow history.
        let rows: Vec<(String, Option<String>, Option<String>, bool)> = sqlx::query_as(
            "SELECT workflow_uuid, name, status, application_version IS ?1
             FROM workflow_status
             WHERE workflow_uuid >= coalesce(?2, '') AND workflow_uuid IS NOT ?2
             ORDER BY workflow_uuid LIMIT ?3",
        )
        .bind(VERSION)
        .bind(after.as_deref())
        .bind(PAGE)
        .fetch_all(pool)
        .await
        .map_err(sql_error)?;
        let last_page = (rows.len() as i64) < PAGE;
        if !rows.is_empty() {
            after = read(store, move |store| {
                let mut last = None;
                for (id, name, status, same_version) in rows {
                    check_workflow_identity(
                        store,
                        &id,
                        name.as_deref(),
                        status.as_deref(),
                        same_version,
                    )?;
                    last = Some(id);
                }
                Ok::<_, DomainError>(last)
            })
            .await?;
        }
        if last_page {
            return Ok(());
        }
    }
}

fn identity_read<T, E: Into<DomainError>>(
    query: impl FnOnce() -> Result<T, E>,
) -> Result<T, DomainError> {
    catch_unwind(AssertUnwindSafe(query))
        .map_err(|_| failed("workflow_reconciliation_task_failed"))?
        .map_err(Into::into)
}

fn check_workflow_identity<S: ExtractionStore + SemanticStore>(
    store: &S,
    id: &str,
    name: Option<&str>,
    status: Option<&str>,
    same_version: bool,
) -> Result<(), DomainError> {
    let inactive = matches!(
        status,
        Some(
            STATUS_SUCCESS
                | STATUS_ERROR
                | STATUS_CANCELLED
                | STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED
        )
    );
    let mut error = failed("workflow_identity_incompatible");
    if let Some(job) = id.strip_prefix("job-") {
        let Some(job) = JobId::new(job.to_owned()) else {
            return Err(error);
        };
        if name == Some(JOBS) {
            if same_version {
                return Ok(());
            }
            if inactive {
                let pending = || -> Result<_, DomainError> {
                    for id in store.job_revisions(&job)? {
                        if attempt_has_pending_work(store, RevisionAttempt::first(id))? {
                            return Ok(true);
                        }
                    }
                    Ok(false)
                };
                if !identity_read(pending).map_err(|mut error| {
                    error.job_id = Some(job.clone());
                    error
                })? {
                    return Ok(());
                }
            }
        }
        error.job_id = Some(job);
    } else {
        let expected = if id.starts_with("revision-") {
            REVISIONS
        } else {
            SEMANTIC
        };
        let revision = match parse_revision_attempt(id) {
            Ok(attempt) => {
                if name == Some(expected)
                    && (same_version || (inactive && !attempt_has_pending_work(store, attempt)?))
                {
                    return Ok(());
                }
                attempt.id
            }
            Err(InvalidAttempt::Retries(id)) => id,
            Err(InvalidAttempt::Revision) => return Err(error),
        };
        error.revision_id = Some(revision);
        error.job_id = identity_read(|| store.revision_job(revision)).map_err(|mut error| {
            error.revision_id = Some(revision);
            error
        })?;
    }
    Err(error)
}

fn attempt_has_pending_work<S: ExtractionStore + SemanticStore>(
    store: &S,
    attempt: RevisionAttempt,
) -> Result<bool, DomainError> {
    let id = attempt.id;
    identity_read(|| -> Result<_, DomainError> {
        // A row ahead of the vault's retry count is unexplained, so its pending work blocks.
        Ok(store.revision_retries(id)? <= attempt.retries
            && (store.revision_is_pending(id)? || store.semantic_is_pending(id)?))
    })
    .map_err(|mut error| {
        error.revision_id = Some(id);
        error
    })
}

#[derive(PartialEq, Eq)]
enum Existing {
    Missing,
    Active,
    Terminal,
    Parked,
    Unowned,
}

async fn existing(
    provider: &SqliteProvider,
    id: &str,
    queue: &str,
) -> Result<Existing, DomainError> {
    let Some(row) = provider
        .get_workflow_status(id)
        .await
        .map_err(engine_failed("workflow_reconciliation_failed"))?
    else {
        return Ok(Existing::Missing);
    };
    match row.status.as_str() {
        STATUS_SUCCESS | STATUS_ERROR => Ok(Existing::Terminal),
        STATUS_CANCELLED | STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED => Ok(Existing::Parked),
        STATUS_PENDING if row.executor_id == EXECUTOR => Ok(Existing::Active),
        // A crash between Durare's resume and enqueue writes can leave a
        // previously unclaimed row pending without an executor.
        STATUS_PENDING if row.executor_id.is_empty() => Ok(Existing::Unowned),
        STATUS_ENQUEUED | STATUS_DELAYED if row.queue_name.as_deref() == Some(queue) => {
            Ok(Existing::Active)
        }
        _ => Err(failed("workflow_state_incompatible")),
    }
}

async fn read<
    S: Send + Sync + 'static,
    T: Send + 'static,
    E: Into<DomainError> + Send + 'static,
>(
    store: &Arc<S>,
    query: impl FnOnce(&S) -> Result<T, E> + Send + 'static,
) -> Result<T, DomainError> {
    let store = store.clone();
    spawn_blocking(move || query(&store))
        .await
        .map_err(|_| failed("workflow_reconciliation_task_failed"))?
        .map_err(Into::into)
}

/// One pass over accepted work the engine has lost or already finished. Rows the
/// engine still runs stay with its own launch recovery.
async fn reconcile<S: ExtractionStore + SemanticStore + Send + Sync + 'static>(
    engine: &DurableEngine,
    provider: &SqliteProvider,
    store: &Arc<S>,
    deadline: Duration,
) -> Result<(), DomainError> {
    const PAGE_SIZE: usize = 128;
    let mut after = 0;
    loop {
        let page = startup_bound(
            Instant::now() + deadline,
            read(store, move |store| store.unfinished_jobs(after, PAGE_SIZE)),
        )
        .await?;
        for job in page.jobs {
            reconcile_job(engine, provider, store, &job, Instant::now() + deadline)
                .await
                .map_err(|mut error| {
                    error.job_id = Some(job);
                    error
                })?;
        }
        let Some(next) = page.next_after else {
            return Ok(());
        };
        after = next;
    }
}

async fn reconcile_job<S: ExtractionStore + SemanticStore + Send + Sync + 'static>(
    engine: &DurableEngine,
    provider: &SqliteProvider,
    store: &Arc<S>,
    job: &JobId,
    deadline: Instant,
) -> Result<(), DomainError> {
    let failed = engine_failed("workflow_reconciliation_failed");
    let options = job_options(job);
    let id = options.workflow_id.as_deref().unwrap();
    let mut parent = None;
    let members = job.clone();
    for revision in startup_bound(
        deadline,
        read(store, move |store| store.job_revisions(&members)),
    )
    .await?
    {
        startup_bound(deadline, async {
            let retries = read(store, move |store| store.revision_retries(revision)).await?;
            let attempt = RevisionAttempt {
                id: revision,
                retries,
            };
            let revision_options = revision_options(attempt);
            let state = existing(
                provider,
                revision_options.workflow_id.as_deref().unwrap(),
                REVISIONS,
            )
            .await?;
            // Read the vault after the engine: a run finishing in between is not pending.
            if read(store, move |store| store.revision_is_pending(revision)).await? {
                if retries == 0 && parent.is_none() {
                    parent = Some(existing(provider, id, JOBS).await?);
                }
                // A missing parent will start missing k=0 children. An existing
                // parent may already have checkpointed the start.
                if retries != 0 || state != Existing::Missing || parent != Some(Existing::Missing) {
                    repair(engine, state, REVISIONS, revision_options, revision.get())
                        .await
                        .map_err(&failed)?;
                }
                return Ok(());
            }
            let semantic_options = semantic_options(attempt);
            let semantic = existing(
                provider,
                semantic_options.workflow_id.as_deref().unwrap(),
                SEMANTIC,
            )
            .await?;
            if semantic != Existing::Active
                && read(store, move |store| store.semantic_is_pending(revision)).await?
            {
                repair(engine, semantic, SEMANTIC, semantic_options, revision.get())
                    .await
                    .map_err(&failed)?;
            }
            Ok(())
        })
        .await
        .map_err(|mut error| {
            error.revision_id = Some(revision);
            error
        })?;
    }
    if let Some(parent) = parent {
        startup_bound(deadline, async {
            repair(engine, parent, JOBS, options, job.as_str())
                .await
                .map_err(&failed)
        })
        .await?;
    }
    Ok(())
}

async fn repair(
    engine: &DurableEngine,
    state: Existing,
    queue: &str,
    options: WorkflowOptions,
    input: impl serde::Serialize + Send,
) -> durare::Result<()> {
    let id = options.workflow_id.as_ref().unwrap();
    match state {
        Existing::Active => return Ok(()),
        Existing::Parked | Existing::Unowned => {
            engine.resume_workflow_on::<()>(id, queue).await?;
            return Ok(());
        }
        Existing::Terminal => {
            engine
                .delete_workflows(std::slice::from_ref(id), false)
                .await?
        }
        Existing::Missing => (),
    }
    engine.start::<_, ()>(queue, input, options).await?;
    Ok(())
}

async fn open_pool(
    path: &Path,
    identity: (u64, u64),
    connections: u32,
) -> sqlx::Result<SqlitePool> {
    let checked = path.to_owned();
    SqlitePoolOptions::new()
        .max_connections(connections)
        .acquire_timeout(if cfg!(test) {
            Duration::from_secs(2)
        } else {
            STARTUP_DEADLINE
        })
        .after_connect(move |connection, _| {
            let result = std::fs::symlink_metadata(&checked).and_then(|metadata| {
                if metadata.is_file() && (metadata.dev(), metadata.ino()) == identity {
                    Ok(())
                } else {
                    Err(std::io::Error::other("verified vault file replaced"))
                }
            });
            Box::pin(async move {
                result.map_err(sqlx::Error::Io)?;
                connection.execute("PRAGMA synchronous=FULL").await?;
                Ok(())
            })
        })
        // SQLite can auto-rollback on FULL while SQLx 0.8.6 retains stale transaction depth.
        .after_release(|connection, _| Box::pin(async move { Ok(!connection.is_in_transaction()) }))
        // SQLx applies these options before the identity check. A schema-reading pragma
        // here could open a replacement's WAL and checkpoint it on rejection.
        .connect_with(
            SqliteConnectOptions::new()
                .filename(path)
                .create_if_missing(false)
                .pragma("fullfsync", "ON")
                .foreign_keys(true)
                // Tolerate longer writer stalls than SQLx's 5 s default while a locked
                // startup still fails visibly, well within STARTUP_DEADLINE.
                .busy_timeout(Duration::from_secs(7)),
        )
        .await
}
