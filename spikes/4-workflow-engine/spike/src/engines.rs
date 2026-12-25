use crate::{
    Fault, LIMIT, PIPELINE_VERSION, SUBMIT_LIMIT,
    bridge::{Bridge, PeerRuntime},
    diagnostics, error,
    vault::{SAVE, STAGE, SqliteVault, canonical, retryable_sqlite},
};
use contract::*;
use durare::{DurableContext, DurableEngine, SqliteProvider, WorkflowOptions, WorkflowQueue};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use std::{collections::BTreeSet, future::Future, path::Path, pin::Pin, sync::Arc, time::Duration};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

const EXTRACT_QUEUE: &str = "extraction";
const EXTRACT: &str = "ingest-revision";
const PUBLISH_QUEUE: &str = "publication";
const PUBLISH: &str = "publish-revision";
const JOB: &str = "ingest-job";
const JOB_QUEUE: &str = "acceptance";
const CONFLICT: &str = "OriginalConflict";
const ACCEPT_DEADLINE: Duration = Duration::from_secs(1);

pub(crate) struct Ingestion {
    pub vault: SqliteVault,
    pub embedder: Box<dyn Embedder + Send + Sync>,
    pub store: Box<dyn VectorStore + Send + Sync>,
    pub bridge: Bridge,
    pub stop: CancellationToken,
    pub naive: bool,
}

fn point_id(id: RevisionId, slot: usize) -> u64 {
    u64::from(id.0.get()) * 10 + slot as u64
}

fn extract(revision: Revision) -> Vec<Memory> {
    revision
        .original
        .lines()
        .enumerate()
        .map(|(slot, text)| Memory {
            id: point_id(revision.id, slot),
            text: text.to_owned(),
        })
        .collect()
}

impl Ingestion {
    fn publish(&self, id: RevisionId) -> Result<()> {
        let revision = self.vault.publication_source(id)?;
        for (i, text) in revision.original.lines().enumerate() {
            let fault = &self.vault.fault;
            fault.sync(["embed.0.before", "embed.1.before", "embed.2.before"][i]);
            let vector = self.embedder.embed(text)?;
            fault.sync(["embed.0.after", "embed.1.after", "embed.2.after"][i]);
            fault.sync(["upsert.0.before", "upsert.1.before", "upsert.2.before"][i]);
            self.store
                .upsert(vec![Point {
                    id: point_id(id, i),
                    vector,
                }])
                .inspect_err(|e| {
                    if e.cause == Cause::Deadline {
                        fault.sync("peer.deadline");
                    }
                    diagnostics::stderr(format_args!("upsert: {e}"));
                })?;
            fault.sync(["upsert.0.after", "upsert.1.after", "upsert.2.after"][i]);
        }
        Ok(())
    }
}

fn backoff(attempt: u64) -> Duration {
    Duration::from_millis(if attempt < 2 { 30 } else { 120 })
}

async fn durare_provider(path: &Path) -> sqlx::Result<SqliteProvider> {
    let pool = SqlitePoolOptions::new()
        .max_connections(5)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(path)
                .create_if_missing(true)
                .foreign_keys(true)
                .journal_mode(SqliteJournalMode::Wal)
                .synchronous(SqliteSynchronous::Full)
                .busy_timeout(Duration::from_secs(5)),
        )
        .await?;
    Ok(SqliteProvider::from_pool(pool))
}

pub async fn start_durare(
    ingestion: Arc<Ingestion>,
    version: &str,
) -> anyhow::Result<DurableEngine> {
    let app_version = "luggage-v1";
    let executor_id = "local";
    let mut builder =
        DurableEngine::builder(Arc::new(durare_provider(&ingestion.vault.path).await?));
    if version != "default" {
        builder.app_version(app_version);
    }
    builder.executor_id(executor_id);
    let patched = version != "unpatched";
    for (queue, workers) in [
        (JOB_QUEUE, SUBMIT_LIMIT),
        (EXTRACT_QUEUE, LIMIT),
        (PUBLISH_QUEUE, LIMIT),
    ] {
        builder.register_queue(
            WorkflowQueue::new(queue)
                .worker_concurrency(workers)
                .base_polling_interval(Duration::from_millis(20))
                .max_polling_interval(Duration::from_millis(100)),
        );
    }
    let jobs = ingestion.clone();
    let extraction = ingestion.clone();
    builder
        .recover_on_launch(true)
        .max_recovery_attempts(i32::MAX)
        .register(JOB, move |ctx, submission| {
            durare_job(ctx, submission, jobs.clone(), patched)
        })
        .register(EXTRACT, move |ctx, revision| {
            durare_extract(ctx, revision, extraction.clone(), patched)
        })
        .register(PUBLISH, move |ctx, (revision, attempt)| {
            durare_publish(ctx, revision, attempt, ingestion.clone(), patched)
        });
    let engine = builder.build().await?;
    anyhow::ensure!(
        version == "default" || engine.app_version() == app_version,
        "DBOS__APPVERSION: expected {app_version}, resolved {}",
        engine.app_version()
    );
    anyhow::ensure!(
        engine.executor_id() == executor_id,
        "DBOS__VMID: expected {executor_id}, resolved {}",
        engine.executor_id()
    );
    engine.launch().await?;
    Ok(engine)
}

pub(crate) struct DurareSubmit {
    pub engine: Arc<DurableEngine>,
    pub runtime: Arc<PeerRuntime>,
    pub fault: Fault,
}

impl Submit for DurareSubmit {
    fn accept(&self, submission: Submission) -> Result<JobId> {
        let input = canonical(submission)?;
        let job = input.request;
        let engine = self.engine.clone();
        let fault = self.fault.clone();
        self.runtime
            .call_with_deadline(ACCEPT_DEADLINE, Effect::Unknown, async move {
                let input = serde_json::to_value(input).expect("serializable submission");
                fault.asynchronous("parent.before").await;
                let handle = engine
                    .start::<_, JobId>(
                        JOB,
                        &input,
                        WorkflowOptions::with_id(format!("job-{}", job.0)).queue(JOB_QUEUE),
                    )
                    .await
                    .map_err(accept_error)?;
                fault.asynchronous("parent.after").await;
                if handle.get_status().await.map_err(accept_error)?.input != input {
                    return Err(error(Cause::Conflict, false, Effect::NotApplied));
                }
                drop(input);
                handle.result().await.map_err(accept_error)
            })
    }
}

fn accept_error(e: durare::Error) -> Error {
    if matches!(&e, durare::Error::Portable(p) if p.name == CONFLICT) {
        return error(Cause::Conflict, false, Effect::NotApplied);
    }
    diagnostics::stderr(format_args!("accept: {e}"));
    error(
        Cause::Storage,
        e.is_retryable()
            || matches!(
                e,
                durare::Error::RecoveryRequired(_) | durare::Error::ObservationFailed(_)
            ),
        Effect::Unknown,
    )
}

fn transaction_error(e: durare::Error) -> durare::Error {
    let environmental = match &e {
        durare::Error::Db(sqlx::Error::Database(db)) => db
            .code()
            .and_then(|code| code.parse().ok())
            .is_some_and(retryable_sqlite),
        durare::Error::Db(
            sqlx::Error::Io(_)
            | sqlx::Error::PoolClosed
            | sqlx::Error::PoolTimedOut
            | sqlx::Error::WorkerCrashed,
        ) => true,
        _ => false,
    };
    if environmental && !e.is_tx_conflict() {
        // Leave conflicts to native live retry; other environmental errors need recovery.
        durare::Error::RecoveryRequired(Arc::new(e))
    } else {
        e
    }
}

fn vault_transaction<'a>(
    ctx: &'a DurableContext,
    name: &str,
    body: impl for<'t, 'c> Fn(
        &'t mut durare::Tx<'c>,
    ) -> Pin<Box<dyn Future<Output = durare::Result<()>> + Send + 't>>
    + Send
    + Sync
    + 'static,
) -> durare::PendingStep<'a, ()> {
    ctx.transaction(name, move |tx| {
        let run = body(tx);
        Box::pin(async move { run.await.map_err(transaction_error) })
    })
}

async fn durare_job(
    ctx: DurableContext,
    submission: Submission,
    app: Arc<Ingestion>,
    patched: bool,
) -> durare::Result<JobId> {
    let fault = &app.vault.fault;
    let originals = Arc::new(submission.revisions);
    let job = submission.request;
    let job_key = i64::from(job.0.get());
    let input = originals.clone();
    let marker = fault.clone();
    vault_transaction(&ctx, "accept-originals", move |tx| {
        let input = input.clone();
        let marker = marker.clone();
        Box::pin(async move {
            tx.execute("INSERT INTO jobs VALUES (?)", &durare::params![job_key]).await?;
            for revision in input.iter() {
                let rid = i64::from(revision.id.0.get());
                let n = tx.execute(
                    "INSERT INTO revisions(id,original,version) VALUES (?,?,1) ON CONFLICT(id) DO NOTHING",
                    &durare::params![rid, revision.original.as_str()],
                ).await?;
                if n == 0 && tx.query_one("SELECT original FROM revisions WHERE id=?", &durare::params![rid])
                    .await?.get::<String>("original") != revision.original {
                    return Err(durare::Error::portable(CONFLICT, "revision belongs to different original"));
                }
                tx.execute("INSERT INTO job_revisions VALUES (?,?)", &durare::params![job_key, rid]).await?;
            }
            marker.asynchronous("accept.before").await;
            Ok(())
        })
    }).await?;
    fault.asynchronous("accept.after").await;

    if cfg!(feature = "changed") && patched && ctx.patch("verify-job-v2").await? {
        vault_transaction(&ctx, "verify-job-v2", move |tx| {
            Box::pin(async move {
                tx.query_one("SELECT id FROM jobs WHERE id=?", &durare::params![job_key])
                    .await?;
                Ok(())
            })
        })
        .await?;
    }

    for (i, revision) in originals.iter().enumerate() {
        let id = revision.id;
        fault.asynchronous(&format!("child.{i}.before")).await;
        ctx.start_workflow::<_, ()>(
            EXTRACT,
            id,
            WorkflowOptions::with_id(format!("revision-{}", id.0)).queue(EXTRACT_QUEUE),
        )
        .await?;
        fault.asynchronous(&format!("child.{i}.after")).await;
    }
    Ok(job)
}

async fn durare_extract(
    ctx: DurableContext,
    id: RevisionId,
    app: Arc<Ingestion>,
    patched: bool,
) -> durare::Result<()> {
    let fault = &app.vault.fault;
    let rid = i64::from(id.0.get());
    if cfg!(feature = "changed") {
        fault.asynchronous("patch.before").await;
        let new_path = !patched || ctx.patch("check-source-v2").await?;
        fault.asynchronous("patch.after").await;
        if new_path {
            let marker = fault.clone();
            vault_transaction(&ctx, "check-source-v2", move |tx| {
                let marker = marker.clone();
                Box::pin(async move {
                    tx.query_one("SELECT id FROM revisions WHERE id=?", &durare::params![rid])
                        .await?;
                    marker.asynchronous("changed.before").await;
                    Ok(())
                })
            })
            .await?;
            fault.asynchronous("changed.after").await;
        }
    }
    let marker = fault.clone();
    let body_fault = fault.inaccessible_database(&app.vault.path, "extract.cantopen");
    vault_transaction(&ctx, "extract", move |tx| {
        let marker = marker.clone();
        let body_fault = body_fault.clone();
        Box::pin(async move {
            let row = tx
                .query_one(
                    "SELECT original FROM revisions WHERE id=?",
                    &durare::params![rid],
                )
                .await?;
            for m in extract(Revision {
                id,
                original: row.get("original"),
            }) {
                tx.execute(SAVE, &durare::params![m.id as i64, rid, m.text])
                    .await?;
            }
            tx.execute(STAGE, &durare::params![1_i64, rid]).await?;
            if let Some(path) = body_fault {
                tx.execute(
                    "ATTACH DATABASE ? AS unopenable",
                    &durare::params![path.to_string_lossy().as_ref()],
                )
                .await
                .inspect_err(|_| diagnostics::stdout(format_args!("at extract.cantopen")))?;
            }
            marker.asynchronous("extract.before").await;
            Ok(())
        })
    })
    .await?;
    fault.asynchronous("extract.after").await;
    fault.asynchronous("publication-start.before").await;
    start_publication(&ctx, id, 0, None).await?;
    fault.asynchronous("publication-start.after").await;
    Ok(())
}

async fn start_publication(
    ctx: &DurableContext,
    id: RevisionId,
    attempt: u64,
    delay: Option<Duration>,
) -> durare::Result<()> {
    // Fixed width lets status find the latest attempt with an indexed range lookup.
    let mut opts =
        WorkflowOptions::with_id(format!("publish-{}-{attempt:020}", id.0)).queue(PUBLISH_QUEUE);
    opts.delay = delay;
    ctx.start_workflow::<_, ()>(PUBLISH, (id, attempt), opts)
        .await?;
    Ok(())
}

async fn durare_publish(
    ctx: DurableContext,
    id: RevisionId,
    attempt: u64,
    app: Arc<Ingestion>,
    patched: bool,
) -> durare::Result<()> {
    let fault = &app.vault.fault;
    let rid = i64::from(id.0.get());
    let step = app.clone();
    let published: std::result::Result<(), Error> = ctx
        .step("publish", move || async move {
            let publish = step.clone();
            let outcome = step.bridge.run(move || publish.publish(id)).await;
            if step.stop.is_cancelled() {
                // Leave this attempt uncheckpointed for recover_on_launch.
                return std::future::pending().await;
            }
            if outcome.is_ok() {
                step.vault.fault.asynchronous("publish.before").await;
            }
            Ok(outcome)
        })
        .await?;
    match published {
        Ok(()) => (),
        Err(e) if e.retryable => {
            fault.asynchronous("retry.before").await;
            let next = attempt
                .checked_add(1)
                .ok_or_else(|| durare::Error::app("publication attempt counter exhausted"))?;
            // Keep the delayed row observable long enough to kill the process in the test.
            let delay = if fault.0.as_ref() == "retry.delayed" {
                Duration::from_secs(2)
            } else {
                backoff(attempt)
            };
            start_publication(&ctx, id, next, Some(delay)).await?;
            fault.asynchronous("retry.after").await;
            fault.asynchronous("retry.delayed").await;
            return Ok(());
        }
        Err(e) => {
            durare_stage(&ctx, fault, rid, -1, "fail", "fail.before", "fail.after").await?;
            return Err(durare::Error::app(e.to_string()));
        }
    }
    fault.asynchronous("publish.after").await;
    if cfg!(feature = "changed") && (!patched || ctx.patch("verify-index-v2").await?) {
        vault_transaction(&ctx, "verify-index-v2", move |tx| {
            Box::pin(async move {
                tx.query_one(
                    "SELECT id FROM revisions WHERE id=? AND stage=1",
                    &durare::params![rid],
                )
                .await?;
                Ok(())
            })
        })
        .await?;
    }
    durare_stage(
        &ctx,
        fault,
        rid,
        3,
        "indexed",
        "indexed.before",
        "indexed.after",
    )
    .await?;
    fault.asynchronous("terminal.before").await;
    Ok(())
}

async fn durare_stage(
    ctx: &DurableContext,
    fault: &Fault,
    rid: i64,
    stage: i64,
    name: &'static str,
    before: &'static str,
    after: &'static str,
) -> durare::Result<()> {
    let marker = fault.clone();
    vault_transaction(ctx, name, move |tx| {
        let marker = marker.clone();
        Box::pin(async move {
            tx.execute(STAGE, &durare::params![stage, rid]).await?;
            marker.asynchronous(before).await;
            Ok(())
        })
    })
    .await?;
    fault.asynchronous(after).await;
    Ok(())
}

pub async fn pipeline(app: Arc<Ingestion>) -> anyhow::Result<()> {
    let mut active = BTreeSet::new();
    let mut tasks = JoinSet::<(RevisionId, Result<()>)>::new();
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            _ = app.stop.cancelled() => break,
            Some(outcome) = tasks.join_next() => {
                let (id, result) = outcome?;
                active.remove(&id);
                if let Err(e) = result {
                    diagnostics::stderr(format_args!("pipeline revision {}: could not persist outcome: {e}", id.0));
                }
            }
            _ = tick.tick(), if active.len() < LIMIT => {
                let vault = app.vault.clone();
                let rows = match app.bridge.run(move || vault.due(LIMIT)).await {
                    Ok(rows) => rows,
                    Err(e) => {
                        diagnostics::stderr(format_args!("pipeline could not read due revisions: {e}"));
                        continue;
                    }
                };
                for (id, stage, version, attempts) in rows {
                    if active.contains(&id) { continue; }
                    if active.len() == LIMIT { break; }
                    active.insert(id);
                    let app = app.clone();
                    tasks.spawn(async move {
                        let task = app.clone();
                        let result = if app.naive {
                            pipeline_step(&task, id, stage, version, attempts)
                        } else {
                            app.bridge.run(move || pipeline_step(&task, id, stage, version, attempts)).await
                        };
                        (id, result)
                    });
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[tokio::test]
async fn durare_recovers_sqlx_worker_failure_from_transaction_body() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vault.db");
    let provider = durare_provider(&path).await.unwrap();
    let mut builder = DurableEngine::builder(Arc::new(provider));
    let interrupted = Arc::new(AtomicBool::new(false));
    builder.register("accept", move |ctx, (): ()| {
        let interrupted = interrupted.clone();
        async move {
            vault_transaction(&ctx, "record", move |tx| {
                let interrupted = interrupted.clone();
                Box::pin(async move {
                    tx.execute("CREATE TABLE accepted(id INTEGER PRIMARY KEY)", &[])
                        .await?;
                    tx.execute("INSERT INTO accepted VALUES (1)", &[]).await?;
                    if !interrupted.swap(true, Ordering::Relaxed) {
                        return Err(sqlx::Error::WorkerCrashed.into());
                    }
                    Ok(())
                })
            })
            .await
        }
    });
    let engine = builder.build().await.unwrap();
    engine.launch().await.unwrap();
    let handle = engine
        .start::<_, ()>("accept", &(), WorkflowOptions::with_id("accept"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let row = handle.get_status().await.unwrap();
            match row.status.as_str() {
                "SUCCESS" => break,
                "ERROR" => panic!("worker interruption recorded as terminal: {:?}", row.error),
                _ => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
    })
    .await
    .unwrap();
    let accepted: i64 = rusqlite::Connection::open(path)
        .unwrap()
        .query_row("SELECT id FROM accepted", [], |row| row.get(0))
        .unwrap();
    assert_eq!(accepted, 1);
    engine.shutdown(Duration::from_millis(250)).await.unwrap();
}

#[cfg(test)]
#[tokio::test]
async fn durare_acceptance_connection_uses_full_synchronous() {
    let dir = tempfile::tempdir().unwrap();
    let mut builder = DurableEngine::builder(Arc::new(
        durare_provider(&dir.path().join("vault.db")).await.unwrap(),
    ));
    builder.register("observe-synchronous", |ctx, (): ()| async move {
        ctx.transaction("observe-synchronous", |tx| {
            Box::pin(async move {
                let row = tx.query_one("PRAGMA synchronous", &[]).await?;
                Ok(row.get::<i64>("synchronous"))
            })
        })
        .await
    });
    let engine = builder.build().await.unwrap();
    engine.launch().await.unwrap();
    let value = engine
        .start::<_, i64>("observe-synchronous", &(), WorkflowOptions::default())
        .await
        .unwrap()
        .result()
        .await
        .unwrap();
    assert_eq!(value, 2);
    engine.shutdown(Duration::from_millis(250)).await.unwrap();
}

fn pipeline_step(
    app: &Ingestion,
    id: RevisionId,
    stage: i64,
    version: i64,
    attempts: u32,
) -> Result<()> {
    let vault = &app.vault;
    if version > PIPELINE_VERSION {
        diagnostics::stderr(format_args!(
            "pipeline revision {}: unsupported stage version {version}",
            id.0
        ));
        return vault.fail(id);
    }
    let outcome = match (stage, version) {
        (0, _) => vault
            .read(id)
            .and_then(|revision| vault.save_memories(id, &extract(revision))),
        (1, 2) => vault.check_source(id),
        (1 | 4, _) => app.publish(id).and_then(|()| vault.record_publication(id)),
        (2, _) => vault.mark_indexed(id),
        _ => unreachable!("dispatcher selects due work only"),
    };
    match outcome {
        Ok(()) => Ok(()),
        Err(_) if app.stop.is_cancelled() => Ok(()),
        // All upserts use stable point IDs, so unknown acknowledgements are replayable.
        Err(e) if e.retryable => vault.retry(id, backoff(u64::from(attempts))),
        Err(e) => {
            diagnostics::stderr(format_args!("pipeline revision {}: {e}", id.0));
            vault.fail(id)
        }
    }
}
