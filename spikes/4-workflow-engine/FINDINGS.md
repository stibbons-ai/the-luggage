# Workflow engine and sync bridge spike

**Decision:** choose Durare 0.5.0 on SQLite, pinned with `luggage-v1`, per [ADR 0014](../../docs/adr/0014-validate-source-revision-workflows-before-selecting-durare.md). Durare-first custody met P1–P6 in the tested scenarios using a native job queue and native revision queue, without an application outbox scheduler. The purpose-built pipeline also passed. See [proposed ADR 0031](../../docs/adr/0031-use-durare-for-source-revision-workflows.md).

## Reproduce

From `spikes/4-workflow-engine/` on macOS with Rust 1.100.1:

```sh
cargo fmt --all --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked -- --nocapture
cargo tree -p contract -e normal
```

The [process suite](spike/tests/recovery.rs) checks four distinct executable digests: base, rebuild with the same workflow, changed durable history, and a distinct compatible rebuild of the changed history. It restarts against the same SQLite file after real SIGKILL or SIGTERM; the fake embedder and store survive in the test process. Run the server with `--engine durare|pipeline`, `--db`, `--embedder` and `--vectors`; use `--qdrant` for the real client. `--version default` and `--version unpatched` are Durare negative controls, not supported upgrade configurations.

## Results

| Property | Pipeline | Pinned Durare | Evidence |
|---|---|---|---|
| P1. Recover exact accepted revisions without the caller | Pass | Pass | `kill_at_each_commit_and_effect_then_rebuild`: both sides of vault acceptance, extraction, each of three embeds and upserts, publication, and indexing. Durare also covered both sides of parent insert and of all five child starts, before and after revision terminal status, and exact `SUCCESS` rows for parents and children. Before durable custody there is no job and resubmission is safe; after custody recovery needed no client. Varied 1, 3 and 5 revisions, including forward and reversed inputs. |
| P2. No duplicate logical memory or point | Pass | Pass | Exact originals, memories, and vectors by point ID; replay and concurrent changed-input 409. `apply_upsert_lose_acknowledgement_then_recover`: two physical writes of point 10, one each of 11 and 12; exactly three logical points. |
| P3. No stored embedding vectors | Pass for sentinel | Pass for sentinel | Scanned raw SQLite database and WAL where present, and every table's text/blob/real values, including workflow inputs and outputs. Scan after kills and completion; controls detect the tested f32, f64 and decimal encodings in database, WAL and rows. |
| P4. Overlapping synchronous ports | Pass | Pass | Search, status and new acceptance worked while both revision slots stalled; more revisions committed while one slot stalled. Direct invocation on the only executor thread stalled search in the negative control. |
| P5. Bounded SIGTERM and recovery | Pass for tested stalls | Pass for tested stalls | Exit under two seconds with both slots held in embedding or publication, together with a partial HTTP request whose body poll was confirmed by `100 Continue`. Durare also stopped under a stalled acceptance transaction. Recovery compared exact sets. Real Qdrant client: outer 400 ms deadline against a TCP blackhole and bounded SIGTERM on a separate 30 s call. |
| P6. Isolated contracts | Pass | Pass | Standalone workspace. `cargo tree -p contract -e normal` contains Serde and its derive closure only. No engine, SQL, HTTP or runtime types in contracts; no product crate changes. |

## Custody and upgrades

Pipeline stores originals, membership and runnable stage together. The former vault-first Durare experiment could leave zero or only some child rows after originals committed; restart needed a client retry, and neither interrupted call had acknowledged acceptance. That gap does not apply when the first durable intent is the native job workflow.

Durare queues a parent under the request ID with canonical originals as input. The first [`ctx.transaction`](https://docs.rs/crate/durare/0.5.0/source/src/context.rs#1237) commits ownership checks, original rows and membership with its [checkpoint](https://docs.rs/crate/durare/0.5.0/source/src/sqlite.rs#614). The parent then uses [`ctx.start_workflow`](https://docs.rs/crate/durare/0.5.0/source/src/context.rs#952) with explicit revision IDs and does not await children. Acceptance awaits the parent under a one-second deadline (504/retryable/unknown on expiry); observation does not cancel the parent. Every submission compares the [canonical stored input](https://docs.rs/crate/durare/0.5.0/source/src/handle.rs#112), including concurrent retries. Bad submissions return 400 before custody. Cross-job original conflicts return 409 and leave no partial vault rows. A Durare rejection reserves its request ID; corrected input needs a new one. The pipeline has no persisted reservation after rollback and accepts corrected input under the same ID.

The default executable-derived version stranded the old pending revision while new work completed; this is a negative control. Durare [filters recovery by version](https://docs.rs/crate/durare/0.5.0/source/src/engine.rs#2662). The pin covers both parent and child, but operators must still preserve replay steps and guard new ones with `ctx.patch`. The suite upgrades unfinished parents and children, interrupts retry, patch and new-step checkpoints, and kills around failure commits. Unpatched incompatible replay after indexing reports failure, never completion. The pipeline uses an explicit stage version and fails unsupported pending versions visibly.

## Progress and failure policy

The HTTP bridge offloads synchronous ports with bounded permits held until the blocking closure returns. Async adapters submit to a private runtime and wait on a synchronous reply channel, with cancellation and a deadline. Revision work has separate admission from HTTP requests; Durare's acceptance queue is independent of its two-slot revision queue. SIGTERM stops accepting connections and dispatching new work, cancels private waits, gives Durare at most 250 ms to drain, and bounds the main runtime shutdown wait at 250 ms. Neither cancellation nor a drain timeout proves effects stopped. An existing local write can commit during drain; process exit is the local barrier.

Publication succeeds only on the fake's HTTP 204 or Qdrant's `Completed`. Tests drove HTTP 202 and 503 (retryable, unknown effect), HTTP 400 (permanent, not applied), and gRPC `Unavailable` and `InvalidArgument` through both engines. Until a confirmed publish and terminal stage/workflow success, no semantic readiness. Transient failures use 30/120 ms backoff in the spike. Pipeline persists the next due time and logs failed polling or failure to persist the outcome. Durare checkpoints publish outcomes and uses durable timers; permanent local transaction failures become terminal errors. Two poison originals did not prevent a later revision finishing on either engine. This does not promise progress through a database outage that prevents recording outcomes or claiming work.

## Costs and limits

| Cost | Pipeline | Durare |
|---|---:|---:|
| Engine-section physical lines including fault hooks, excluding shared SQLite/HTTP code | 79 | 273 |
| Normal dependency-graph nodes including `spike` (prune `durare` for pipeline, features still unified) | 156 | 211 |
| Additional SQLite tables beyond four vault tables | 0 | 10 Durare tables plus `_sqlx_migrations` |
| Server TCP listeners | 1 | 1 |
| Extra originals | None | One canonical copy in each job workflow input, including a rejected conflict if admitted to the queue |

Durare materializes a pending recovery snapshot; parent memory also includes the full decoded submission. Canonicalization and duplicate comparison operate on the whole request. The spike uses Axum's default 2 MiB JSON body limit and groups up to five revisions; neither peak recovery memory nor large-batch performance was measured. Choose product limits separately.

For [ADR 0025](../../docs/adr/0025-limit-forgetting-to-managed-data.md), quiesce affected work and delete every workflow input/history record containing the forgotten original, as well as vault and index data. Durare 0.5.0 [`DurableEngine::delete_workflows`](https://docs.rs/crate/durare/0.5.0/source/src/engine.rs#2498) [deletes rows and cascades history](https://docs.rs/crate/durare/0.5.0/source/src/sqlite.rs#1341); select affected IDs explicitly where revisions are shared. Deletion was not tested and the API alone is not a cross-store deletion protocol. Once the parent row is deleted, its request ID no longer identifies a canonical prior submission; explicitly submitting it again can create new work.

One macOS server per vault, loopback and synthetic originals with three memories and three one-point upserts. No claim for power loss, concurrent servers, full HTTP admission saturation, real Qdrant success, real embeddings or sustained load. Crash hooks bound public workflow operations and application transactions; they do not interrupt every engine-internal SQLite write. Sentinel scanning covers specified encodings, not arbitrary future formats.
