# Workflow engine and sync bridge spike

**Question:** Can Durare 0.5.0 on SQLite meet [ADR 0014](../../docs/adr/0014-validate-source-revision-workflows-before-selecting-durare.md) without a second scheduler? **Recommendation:** use the purpose-built pipeline. The public Durare enqueue boundary tested here leaves a gap after originals commit. The pipeline makes acceptance and due work one vault transaction.

## Run

From `spikes/4-workflow-engine/` on macOS with Rust 1.100.1:

```sh
cargo fmt --all --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked -- --nocapture
cargo tree -p contract -e normal
```

The harness starts the tested binary, builds two more with `rebuilt` (same workflow) and `changed` (added durable step), prints and compares SHA-256 digests, and restarts against the same SQLite file. The test process retains both HTTP fake peers across server SIGKILL and SIGTERM. The server accepts `--engine durare|pipeline`, `--db`, `--embedder` and `--vectors`; `--qdrant` substitutes the real client. Durare uses the fixed version `luggage-v1` unless run with `--version default`; `--version unpatched` disables the patch branch in the changed build for a negative control.

## Results

Test names below are in [the process suite](spike/tests/recovery.rs).

| Criterion | Pipeline | Durare 0.5.0 | Evidence |
|---|---|---|---|
| 1. One workflow per source revision, grouped by ingestion job | Pass | Pass after enqueue | `exact_sets_request_replay_and_conflict`: groups of 1, 3 and 5 revisions; two in-flight workers; forward and reverse inputs; repeated requests return the same job; changed input returns 409. Compared exact originals, memory rows and point IDs; Durare also had exactly one successful workflow row per revision. |
| 2. Crash, restart and rebuild without loss or duplicate logical effects | Pass | Fails atomic acceptance and default-version recovery. Once enqueued, pinned compatible workflows recover; incompatible unpatched history fails visibly. | `kill_at_each_commit_and_effect_then_rebuild`, `crash_at_retry_and_upgrade_checkpoints`, `durare_acceptance_can_partially_enqueue`, `upgrade_retains_or_visibly_rejects_unfinished_history`, `apply_upsert_lose_acknowledgement_then_recover`. The lost acknowledgement produced two physical writes of point 10 and one each of 11 and 12; three distinct points. |
| 3. No persisted vectors | Pass for sentinel | Pass for sentinel | Scanned raw database, WAL when present, and every table's text/blob/real values after SIGKILL (including after embedding but before publication recording), and after completion. `vector_scanner_positive_control_covers_database_wal_and_rows` detects f32 and f64 in both byte orders and decimal spellings in all three locations. |
| 4. Search, status and submit overlap with ingestion; recover from outage without restart | Pass | Pass for enqueued work | `overlap_search_status_submit_and_ingestion_while_embedder_stalls`: another four revisions complete while the first is stalled. `naive_synchronous_port_call_starves_single_thread_executor`: the same stalled peer blocks search when a port runs directly on the only executor thread. `refused_connections_outlast_retry_series_and_recover_without_restart`: six connection refusals span both fast retries and backed-off retries; lexical results remain available, success is not reported early. |
| 5. Bounded shutdown with stalled peers | Pass | Pass | `sigterm_bounds_shutdown_with_outbound_and_partial_inbound_peers`: embedder or vector store blocked with a half-sent HTTP request, exit under two seconds and completion after restart. `qdrant_client_deadline_and_shutdown_with_tcp_blackhole`: Qdrant client 1.21.0 attempts an upsert against a TCP listener that accepts the connection but never replies; the 400 ms call reaches the deadline path, and both servers exit within the same bound during a separate call with a 30 s deadline. |
| 6. Findings and decision | Proposed | Not selected | [ADR 0031](../../docs/adr/0031-use-a-sqlite-ingestion-pipeline.md). |
| 7. Contract and product isolation | Pass | Pass | Standalone workspace. `cargo tree -p contract -e normal`: Serde and its derive dependencies only; no Tokio, HTTP, SQL or engine. |

## Acceptance and rebuilds

**Observed:** with Durare, killing after originals commit and before the first enqueue leaves durable originals and job membership, but zero workflows. Killing after the first enqueue of three recovers just that one; the job remains incomplete. Neither case got a success response. Resubmitting the same request supplies the missing workflows; restart alone does not. The pipeline recovers all due revisions without any client after the same vault commit; before that commit the job is absent and can be resubmitted.

The Durare builder registers the workflow and opts into `recover_on_launch` before serving. In Durare 0.5.0, [`start` calls `insert_run`](https://docs.rs/crate/durare/0.5.0/source/src/engine.rs#1936), which [inserts workflow status](https://docs.rs/crate/durare/0.5.0/source/src/engine.rs#3046); the SQLite implementation [executes the insert on its own pool](https://docs.rs/crate/durare/0.5.0/source/src/sqlite.rs#293), not on the caller's transaction. The registry-free [`DurareClient::enqueue` uses the same provider method](https://docs.rs/crate/durare/0.5.0/source/src/client.rs#173). [`ctx.transaction` takes a transaction body](https://docs.rs/crate/durare/0.5.0/source/src/context.rs#1237) and SQLite [commits the local writes and checkpoint together](https://docs.rs/crate/durare/0.5.0/source/src/sqlite.rs#643); this is how the extraction and indexing steps work here, not a way to enqueue from the vault's acceptance transaction. Merely putting both sets of tables in one file does not compose their transactions.

**Inference:** with this acceptance path, persist enqueue intents with originals, then dispatch at startup and during normal operation. Retry unresolved intents by stable workflow ID and clear each only when the workflow exists. A startup-only scan cannot repair a live enqueue error or a dropped HTTP handler without another restart or request retry. That outbox consumer schedules Durare work and is a second dispatcher under ADR 0014. Writing Durare's internal schema directly would couple acceptance to undocumented enqueue internals. A native durable job coordinator that itself takes custody first and starts child workflows is a different topology; no such coordinator was tested, and it would not give the vault adapter a public transaction-scoped enqueue API.

**Observed:** the default Durare version changed on a same-workflow rebuild. The previous row stayed `PENDING` with the old version while new work finished; neither an error nor loss of stored originals. The [default is executable SHA-256](https://docs.rs/crate/durare/0.5.0/source/src/engine.rs#327); [`recover_on_launch` snapshots matching pending rows](https://docs.rs/crate/durare/0.5.0/source/src/engine.rs#1524) and [filters by application version and executor](https://docs.rs/crate/durare/0.5.0/source/src/engine.rs#2662). [SQLite queue claims also filter by version](https://docs.rs/crate/durare/0.5.0/source/src/sqlite.rs#844). Pinning the version enables compatible replay; it does not make incompatible code compatible. With a step inserted before a recorded extraction, pinning without a patch gave `ERROR` with both step names, not a silent skip. With an awaited [`ctx.patch` at the insertion site](https://docs.rs/crate/durare/0.5.0/source/src/context.rs#811), old histories keep the old sequence, new histories persist a marker and take the new branch. Retain the old branch while it can be replayed and keep the marker name stable. The pipeline kept V1 pending rows on their original stage map; new rows used V2's extra durable check.

## Cost and bridge

| Cost | Pipeline | Durare |
|---|---:|---:|
| Engine section in `spike/src/engines.rs` (physical lines, including fault hooks; excluding shared extraction, publishing, SQLite and HTTP glue) | 58 | 138 |
| Normal package nodes reachable from `spike`, including `spike` (prune `durare` for pipeline; one shared lockfile, features still unified) | 156 | 211 |
| Additional SQLite tables beyond four vault tables | 0 | 10 Durare tables plus `_sqlx_migrations` |
| Server-owned TCP listeners | 1 | 1 |

The fakes share a separate test listener; the real-client deadline test adds a TCP blackhole listener. Neither engine needs a server sidecar. The pipeline claims at most two due revisions in one process, leaves the backlog in SQLite and orders by due time. The Durare path uses its queued dispatcher and writes per-attempt outcomes and durable timers during an outage. Durare also materializes the pending recovery snapshot; the spike did not measure that snapshot at scale.

HTTP handlers use bounded `spawn_blocking` for the synchronous vault ports. Background ingestion caps its blocking work on the same executor pool; a port over an async client submits to a private runtime and waits on a synchronous reply channel. It never uses `Runtime::block_on` on an HTTP executor thread. A shutdown token and an outer deadline cancel the private request; an unknown vector write can be replayed because IDs are stable. The Qdrant adapter requests a waited upsert and treats only `Completed` as success. SIGTERM stops accepting requests, signals cancellation, allows a 250 ms Durare drain where applicable and bounds the Tokio shutdown wait at 250 ms. It does not drain incomplete HTTP bodies. The process tests assert a two-second bound, not a latency target. Representative observed search/status/submit round trips during stalled embedding were 0.7/0.6/0.8 ms for the pipeline and 0.8/0.8/2.0 ms for Durare.

## Limits

One macOS process per vault, one revision ID namespace, loopback HTTP, synthetic originals with three memories and three one-point upsert batches. No power-loss, multi-process ownership, real Qdrant success, real model, sustained-load or memory benchmark. Crash hooks cover application transactions and effects, observed Durare enqueue/terminal boundaries, and retry and upgrade checkpoints; they do not instrument every internal Durare migration, queue claim or metadata write. Sentinel scanning is evidence for the tested encodings; the publication inputs and checkpoint output types keep vectors separate by construction.
