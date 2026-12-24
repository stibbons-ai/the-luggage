# Workflow engine and sync bridge spike

**Proposed choice:** Durare 0.5.0 on SQLite with a pinned application version (`luggage-v1`). Native acceptance, extraction and delayed publication queues, no second scheduler (application code that decides when to run or retry durable work). A process supervisor restarting the server does not schedule workflows. See [ADR 0014](../../docs/adr/0014-validate-source-revision-workflows-before-selecting-durare.md) and [proposed ADR 0031](../../docs/adr/0031-use-durare-for-source-revision-workflows.md).

## Reproduce

From `spikes/4-workflow-engine/` on macOS with Rust 1.100.1:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --locked
cargo tree --locked -p contract -e normal
```

The [process suite](spike/tests/recovery.rs) compares four distinct executable digests: base, compatible rebuild, changed history, and compatible rebuild of the changed history. It restarts against the same SQLite file after SIGKILL or SIGTERM; the fake peers survive in the test process. Run the server with `--engine durare|pipeline`, `--db`, `--embedder` and `--vectors`; `--qdrant` selects the real client. Durare's `--version default` and `--version unpatched` are negative controls.

## Results

| Property | Evidence on both engines unless noted |
|---|---|
| P1. Recover exact accepted revisions | SIGKILL at application checkpoints across separately rebuilt binaries; revision counts and order vary. Both engines finish exact sets after an injected publication open fault. In the write-lock tests the pipeline finishes in process; Durare exits on failed live recovery or a failed launch sweep and finishes after restart. Durare also rolls back and requeues extraction after an injected transaction-body open fault. Durare recovers parent and child work past the default cap; terminal job failure reports only unscheduled revisions. |
| P2. No logical duplicates | Exact originals, memories and vectors by point ID; replay and concurrent changed-input 409. Lost upsert acknowledgement produces two physical writes of point 10, one each of 11 and 12; exactly three logical points. |
| P3. No stored sentinel vector | Scan raw database and WAL/rollback journal when present, all text/blob/real cells, and decoded Durare `DBOS_JSON` payloads. Raw scans include base64 inner fragments for all three alignments. Scan failure, retry, kill and completion histories. Controls detect f32/f64/decimal needles and a real Durare vector checkpoint in its decoded row, WAL and checkpointed DB. Not a proof for arbitrary encodings. |
| P4. Overlapping synchronous ports | Search/status/new acceptance work while both publication slots stall. Reads progress with all four submit permits held; excess submits get retryable 503/NotApplied. On both engines a one-revision job returned 200 and completed while a batch was held after custody commit (during Durare fan-out). Both engines extracted five revisions and indexed the three healthy ones while two retried; with immediate connection refusal all eight revisions became lexical before healing. Direct synchronous invocation starves the one-thread executor in the negative control. |
| P5. Bounded shutdown and recovery | Exit within two seconds with stalled embeddings, upserts and half-sent inbound bodies (`100 Continue` observed); Durare also under stalled acceptance. Restart compares exact sets. Real Qdrant client: outer 400 ms deadline against a TCP blackhole; separate shutdown case with 30 s outer deadline. |
| P6. Isolated contracts | Standalone workspace. `cargo tree --locked -p contract -e normal` contains Serde and its derive closure only. No engine, SQL, HTTP or runtime types in contracts; no product crate changes. |

## Custody and upgrades

Pipeline stores originals, membership and runnable stage together. Durare queues `job-<request>` with canonical originals as input, then commits originals and membership with the native transaction checkpoint. This amends ADR 0014: under the job workflow, each revision gets an extraction workflow (`revision-<id>`) and a chain of publication workflows (`publish-<id>-<20-digit attempt>`), rather than one workflow per revision. The job acknowledges only after fan-out and success; a one-second observation deadline is retryable/unknown (504) and does not cancel the parent. Status can return 404 before the queued job commits custody; a 404 does not disprove submission. Repeat with the same request ID and content. HTTP 400 covers canonical validation and malformed JSON (the latter lacks the structured error body); ownership and changed request input return 409. The rejected job retains the request ID. Child insertion and its parent's start checkpoint are separate commits; replay with stable IDs closes the gap without an application outbox dispatcher.

Both engines commit originals in WAL mode with `synchronous=FULL` (asserted on their write connections); Durare's stock provider uses `NORMAL`. The Durare pool has five connections, foreign keys and a 5 s busy timeout. macOS `fullfsync` remains off by default. Power loss was not tested.

Default executable-derived versioning stranded old pending work while new work completed. Pinning covers all three workflow types; guard modified history with `ctx.patch`. Unpatched replay after indexing reports failure, never completion. The pipeline uses a per-revision stage version and reports unsupported pending versions as failed. Durare's startup migrations bypass [ADR 0028](../../docs/adr/0028-distribute-a-standalone-client-and-server-binary.md)'s approval gate; old binaries refuse newer schemas (inspection only). Review migrations on each version bump.

Durare defaults to a 100-recovery cap; set `i32::MAX`, the engine's counter limit, so operational restart counts do not park work. Pipeline has no restart cap. A process-crashing workflow can be tried on every restart in either design. Durare's caught panic still parks the run (`ParkAfterPanic`); `resume_workflow` requeues parked work and is a no-op for `ERROR` (source inspection, not tested).

## Progress and failure policy

Durare has four acceptance workers, matching submit permits, and two each for extraction and publication. The five-connection pool handled the tested overlap; queue workers do not hold connections while waiting on remote peers. Native delayed publication attempts release their slots during backoff. Each retry retains a workflow row and two operation rows; replay per attempt stays bounded, total history grows linearly. The pipeline stores the next due time and a counter. Use a longer production backoff cap than the spike's 30/120 ms.

Only Durare separates lexical extraction from stalled publication; the pipeline shares two slots, so hung peers delay extraction. Durare requires successful extraction, vault stage 3 and terminal success of the latest publication attempt before reporting indexed. **Open decision for Daniel:** ingestion write ownership and status source. The spike bypasses its write ports with `durare::Tx` and joins `workflow_status`. An adapter with its own connection cannot share that checkpoint. Durare's `transaction_on` with `system_datasource()` supplies the native connection in the checkpoint transaction (0.5.0 `context.rs:1386–1397,1437`; source inspection). The adversary demonstrated commit/rollback with a small synchronous trait, an `unsafe` shared SQLite handle and an adapter per transaction doing synchronous SQL on an async worker. The spike did not test this with its vault ports, or test idempotent port calls in ordinary steps.

Both engines classify SQLite by primary result code: busy, locked, out of memory, I/O, full, cannot open and WAL protocol are retryable with unknown effect. Constraint, schema, corruption, not-a-database and read-only stay permanent at the application SQL boundary. Durare natively retries busy and locked transaction-body errors without a limit. Every transaction body must map the other environmental codes to `Error::RecoveryRequired` before failure can be checkpointed; the spike's `vault_transaction` wrapper does this. The wrapper is a Durare integration cost: in adversary testing, stock Durare ended workflows as `ERROR` on "cannot open" and in one of two "disk full" cases. The spike tests real `CANTOPEN` at publication open and, for Durare, via `ATTACH` after extraction writes; exact sets prove rollback and replay. Permanent failure is terminal (also with a new request ID by inspection only). [ADR 0010](../../docs/adr/0010-separate-ingestion-acceptance-from-success.md) still requires retry identity, stage reset and status mapping for failed sources. Poisoned writes did not stop later revisions.

No ingestion progress is claimed while a database outage prevents writes or claims. The pipeline resumes in process after repair (long outage observed by the adversary; regression covers a shorter lock). Durare's unlimited live transaction retry does not cover step results, child starts or claims. An interrupted run still gets at most eight failed live claim attempts; the launch sweep stops on its first claim error. The spike logs exhausted claims, live lost claims and `recover-on-launch failed`, then exits non-zero via bounded shutdown. Operator SIGTERM can win and exit 0. The regressions observe exit and exact completion after restart. The server can print `ready` before the launch sweep fails; readiness does not prove recovery. A supervisor must treat early exit after readiness as a failed start and restart with backoff. Reads go down on exit; whether this fits ADR 0014 and [ADR 0027](../../docs/adr/0027-prioritize-concurrent-progress-over-latency-targets.md) is part of Daniel's decision.

On every Durare upgrade run `durare_exits_after_exhausting_recovery_claims`, `durare_exits_after_losing_recovery_claim` and `durare_exits_when_launch_recovery_cannot_claim`: detection depends on event wording and levels. Source audit: no other identifiable transient abandonment event in the supported one-server, all-queued configuration. No guarantee for a caught panic, recovery-counter overflow, external workflow state changes or a lost dequeue-commit reply indistinguishable from ordinary contention. In-process `recover()` requires every selected run to have stopped.

HTTP tests cover confirmed 204, unconfirmed 202, retryable 503 and permanent 400 from the vector fake; gRPC `Unavailable` and `InvalidArgument` drive the Qdrant client through both engines. Qdrant request contents and `Completed`/`WaitTimeout`/other mapping were inspected only. The client can make two 5 s RPC attempts, with separate connection and reconnection time; 10 s is not a total cap. The hidden resend can write twice; stable point IDs make replay safe. Product code should set `.timeout()` explicitly.

Blocking permits stay held until the closure returns. The main Tokio runtime uses two async workers and up to 11 blocking workers; the private adapter runtime uses one async worker. A fifth simultaneous read gets 503 even with no ingestion; choose a product limit or bounded wait. [ADR 0011](../../docs/adr/0011-drive-ingestion-from-durable-state.md)'s interactive-work priority was not tested. After startup, SIGTERM stops admission and dispatch and cancels outbound waits; the stalled-peer tests prove a two-second total bound. Cancellation and timeout do not prove a local write stopped; process exit is the barrier. Startup does not handle SIGTERM promptly: the adversary observed 21 seconds with Durare's database write-locked.

## Costs and limits

| Cost | Pipeline | Durare |
|---|---:|---:|
| Normal dependency-graph nodes including `spike` (prune `durare` and `sqlx` only for pipeline; features still unified) | 156 | 211 |
| Tables beyond the four vault tables | 0 | 10 Durare tables plus `_sqlx_migrations` |
| TCP listeners | 1 | 1 |
| Extra originals | None | A canonical copy per job workflow, including rejected inputs |

Durare materializes a pending recovery snapshot; each parent holds its decoded submission. Axum's default 2 MiB JSON limit applies. Peak memory was not measured.

One release run per row on Apple M4 Max, loopback with healthy fake peers, fresh vault each time. The one-revision request started 51–53 ms after the batch request. Times are request-to-response, not ingestion completion.

| Engine | Batch revisions | Batch response | One-revision response |
|---|---:|---:|---:|
| Pipeline | 5,000 | 200 in 30 ms | 200 in 1 ms |
| Pipeline | 10,000 | 200 in 44 ms | 200 in 1 ms |
| Durare | 5,000 | 504 in 1,003 ms | 200 in 412 ms |
| Durare | 10,000 | 504 in 1,004 ms | 200 in 464 ms |

The pipeline batches responded before the small request started. Durare's batch 504s were retryable with unknown effect. In a separate release run, 200 healthy Durare revisions completed in 6.67 s with 100 workflows reclaimed before passing busy and locked through, versus 3.95 s and zero reclaimed after. Four large jobs can still fill all acceptance workers. **Open decision for Daniel:** maximum job size.

Workflow inputs have no retention bound ([ADR 0015](../../docs/adr/0015-separate-source-identity-from-content.md)); a base64-encoded rejected input can be the only copy of its content. A deletion plan based only on vault tables misses it. [Forgetting](../../docs/adr/0025-limit-forgetting-to-managed-data.md) must quiesce affected work and cover engine inputs/history, vault and index. Durare's deletion API cascades history, but deletion was not tested and deleting the job removes its replay guarantee.

Single server/vault on macOS, loopback and synthetic originals. Multiple vaults would have separate engines/queues; their per-vault limits do not bound total embedder load. Not tested: multi-vault load, several servers on one DB, power loss, real Qdrant success or sustained load. Crash hooks bound application operations, not individual engine-internal SQLite writes.
