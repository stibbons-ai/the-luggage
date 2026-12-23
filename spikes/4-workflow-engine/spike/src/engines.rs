use crate::{
    Fault, LIMIT, PIPELINE_VERSION,
    bridge::Bridge,
    error,
    vault::{SAVE, STAGE, SqliteVault},
};
use contract::*;
use durare::{DurableContext, DurableEngine, SqliteProvider, WorkflowOptions, WorkflowQueue};
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

const QUEUE: &str = "ingestion";
const WORKFLOW: &str = "ingest-revision";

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
        let revision = self.vault.read(id)?;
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
                    eprintln!("upsert: {e}");
                })?;
            fault.sync(["upsert.0.after", "upsert.1.after", "upsert.2.after"][i]);
        }
        Ok(())
    }
}

fn backoff(attempt: u32) -> Duration {
    Duration::from_millis(if attempt < 2 { 30 } else { 120 })
}

pub async fn start_durare(
    ingestion: Arc<Ingestion>,
    version: &str,
) -> anyhow::Result<DurableEngine> {
    let url = format!("sqlite://{}", ingestion.vault.path.display());
    let provider = Arc::new(SqliteProvider::connect(&url).await?);
    let mut builder = DurableEngine::builder(provider);
    if version != "default" {
        builder.app_version("luggage-v1");
    }
    let patched = version != "unpatched";
    builder
        .recover_on_launch(true)
        .register_queue(
            WorkflowQueue::new(QUEUE)
                .worker_concurrency(LIMIT)
                .base_polling_interval(Duration::from_millis(20))
                .max_polling_interval(Duration::from_millis(100)),
        )
        .register(WORKFLOW, move |ctx, revision| {
            durare_workflow(ctx, revision, ingestion.clone(), patched)
        });
    let engine = builder.build().await?;
    engine.launch().await?;
    Ok(engine)
}

pub async fn enqueue(engine: &DurableEngine, fault: &Fault, id: RevisionId) -> Result<()> {
    fault.asynchronous("enqueue.before").await;
    engine
        .start::<_, ()>(
            WORKFLOW,
            id,
            WorkflowOptions::with_id(format!("revision-{}", id.0)).queue(QUEUE),
        )
        .await
        .map_err(|e| {
            eprintln!("enqueue: {e}");
            error(Cause::Storage, true, Effect::Applied)
        })?;
    fault.asynchronous("enqueue.after").await;
    Ok(())
}

async fn durare_workflow(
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
            ctx.transaction("check-source-v2", move |tx| {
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
    ctx.transaction("extract", move |tx| {
        let marker = marker.clone();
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
            marker.asynchronous("extract.before").await;
            Ok(())
        })
    })
    .await?;
    fault.asynchronous("extract.after").await;
    let mut attempt = 0;
    loop {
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
            Ok(()) => break,
            Err(e) if e.retryable => {
                fault.asynchronous("retry.before").await;
                ctx.sleep(backoff(attempt)).await?;
                fault.asynchronous("retry.after").await;
                attempt = attempt.saturating_add(1);
            }
            Err(e) => return Err(durare::Error::app(e.to_string())),
        }
    }
    fault.asynchronous("publish.after").await;
    let marker = fault.clone();
    ctx.transaction("indexed", move |tx| {
        let marker = marker.clone();
        Box::pin(async move {
            tx.execute(STAGE, &durare::params![3_i64, rid]).await?;
            marker.asynchronous("indexed.before").await;
            Ok(())
        })
    })
    .await?;
    fault.asynchronous("indexed.after").await;
    fault.asynchronous("terminal.before").await;
    Ok(())
}

pub async fn pipeline(app: Arc<Ingestion>) -> anyhow::Result<()> {
    let mut active = BTreeSet::new();
    let mut tasks = JoinSet::new();
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    loop {
        tokio::select! {
            biased;
            _ = app.stop.cancelled() => break,
            Some(outcome) = tasks.join_next() => {
                let (id, result) = outcome?;
                active.remove(&id);
                if let Err(e) = result { eprintln!("pipeline: {e}"); }
            }
            _ = tick.tick(), if active.len() < LIMIT => {
                let vault = app.vault.clone();
                // Fetch at most LIMIT rows including claims owned by this single dispatcher.
                for (id, stage, version, attempts) in app.bridge.run(move || vault.due(LIMIT)).await? {
                    if !active.insert(id) { continue; }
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

fn pipeline_step(
    app: &Ingestion,
    id: RevisionId,
    stage: i64,
    version: i64,
    attempts: u32,
) -> Result<()> {
    let vault = &app.vault;
    match (stage, version) {
        (_, version) if version > PIPELINE_VERSION => vault.fail(id),
        (0, _) => vault.save_memories(id, &extract(vault.read(id)?)),
        (1, 2) => vault.check_source(id),
        (1 | 4, _) => match app.publish(id) {
            Ok(()) => vault.record_publication(id),
            Err(_) if app.stop.is_cancelled() => Ok(()),
            // All upserts use stable point IDs, so unknown acknowledgements are replayable.
            Err(e) if e.retryable => vault.retry(id, backoff(attempts)),
            Err(_) => vault.fail(id),
        },
        (2, _) => vault.mark_indexed(id),
        _ => unreachable!("dispatcher selects due work only"),
    }
}
