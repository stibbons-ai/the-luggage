# Workflow engine and sync bridge spike

**Proposed choice:** Durare 0.5.0 on SQLite with a pinned application version (`luggage-v1`). Native acceptance, extraction and delayed publication queues, no second scheduler, per [ADR 0014](../../docs/adr/0014-validate-source-revision-workflows-before-selecting-durare.md). See [proposed ADR 0031](../../docs/adr/0031-use-durare-for-source-revision-workflows.md).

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
| P1. Recover exact accepted revisions | SIGKILL before and after acceptance, extraction, three embed calls, three upserts, publication and indexing; separately rebuilt restart. Durare also covered parent insertion, all five child starts, publication attempt zero, delayed successor scheduling (including a persisted `DELAYED` row), and publication terminal success. Embed/upsert markers vary 1, 3 and 5 revisions; child-start markers use five; other markers use one. Inputs include forward and reverse order; request replay covers nine revisions. Durare parent, extraction and publication recover after seeding the former cap above 100. Terminal job failure reports unscheduled revisions without treating a shared, successful revision as failed. |
| P2. No logical duplicates | Exact originals, memories and vectors by point ID; replay and concurrent changed-input 409. Lost upsert acknowledgement produces two physical writes of point 10, one each of 11 and 12; exactly three logical points. |
| P3. No stored sentinel vector | Scan raw database and WAL/rollback journal when present, all text/blob/real cells, and decoded Durare `DBOS_JSON` payloads. Raw scans include base64 inner fragments for all three alignments. Scan failure, retry, kill and completion histories. Controls detect f32/f64/decimal needles and a real Durare vector checkpoint in its decoded row, WAL and checkpointed DB. Not a proof for arbitrary encodings. |
| P4. Overlapping synchronous ports | Search/status/new acceptance work while both publication slots stall. Four submit permits and a separate four-permit read bridge: proved read progress with all submit permits held and retryable 503/NotApplied on excess submit, plus read traffic alongside four healthy submitters. Both engines made all five revisions lexical and indexed the three healthy ones while two retried on HTTP 500; with eight revisions and connection refusal all eight became lexical before healing. Exact sets after healing. Direct synchronous invocation starves the one-thread executor in the negative control. |
| P5. Bounded shutdown and recovery | Exit within two seconds with stalled embeddings, upserts and half-sent inbound bodies (`100 Continue` observed); Durare also under stalled acceptance. Restart compares exact sets. Real Qdrant client: outer 400 ms deadline against a TCP blackhole; separate shutdown case with 30 s outer deadline. |
| P6. Isolated contracts | Standalone workspace. `cargo tree --locked -p contract -e normal` contains Serde and its derive closure only. No engine, SQL, HTTP or runtime types in contracts; no product crate changes. |

## Custody and upgrades

Pipeline stores originals, membership and runnable stage together. Durare queues `job-<request>` with canonical originals as input, then commits originals and membership with the native transaction checkpoint. It starts `revision-<id>` extraction children, and each starts `publish-<id>-<20-digit attempt>` after committing memories. The job acknowledges only after fan-out and success; a one-second observation deadline is retryable/unknown (504) and does not cancel the parent. Every submission compares the stored canonical input. HTTP 400 covers canonical validation only; ownership and changed request input return 409. The rejected job retains the request ID. The former vault-first design could commit custody and lose fan-out unless the client retried; native parent replay closes that gap without an application outbox dispatcher. Child insertion and its parent's start checkpoint are separate commits; stable IDs permit replay between them.

Both engines commit originals in WAL mode with `synchronous=FULL` (asserted on their write connections); Durare's stock provider uses `NORMAL`. The Durare pool has five connections, foreign keys and a 5 s busy timeout. macOS `fullfsync` remains off by default. Power loss was not tested.

Default executable-derived versioning stranded old pending work while new work completed. Pinning covers all three workflow types; guard modified history with `ctx.patch`. Unpatched replay after indexing reports failure, never completion. The pipeline uses a per-revision stage version and reports unsupported pending versions as failed. Durare's startup migrations bypass [ADR 0028](../../docs/adr/0028-distribute-a-standalone-client-and-server-binary.md)'s approval gate; old binaries refuse newer schemas. Review migrations on each version bump.

Durare defaults to a 100-recovery cap; set `i32::MAX`, the engine's counter limit, so operational restart counts do not park work. Pipeline has no restart cap. A process-crashing workflow can be tried on every restart in either design. Durare's caught panic still parks the run (`ParkAfterPanic`); `resume_workflow` requeues parked work and is a no-op for `ERROR` (source inspection, not tested).

## Progress and failure policy

Durare queues have 1/2/2 workers (accept/extract/publish). `ctx.start_workflow` uses the native queue's `DELAYED` state for each retry; the previous workflow ends instead of occupying a slot during backoff. Each transient publication attempt retains one workflow row and two operation rows (publish outcome and successor start); replay per attempt stays bounded, total history grows linearly. The pipeline stores the next due time and a counter. The 30/120 ms delays are application retry intervals only; use a longer backoff cap in production.

Lexical readiness is independent of indexing. Durare indexes only after extraction succeeds, vault stage 3 commits and the latest publication attempt succeeds. It writes inside `durare::Tx` rather than via `save_memories`, `record_publication` and `mark_indexed`, and status joins `workflow_status`. **Open decision for Daniel:** ingestion write ownership and status source; a persistence adapter behind the ports cannot join that transaction. Idempotent port calls inside ordinary steps were not tested.

Both engines treat permanent failure as terminal, even with a new request ID. [ADR 0010](../../docs/adr/0010-separate-ingestion-acceptance-from-success.md) requires retrying failed sources: needs retry identity, stage reset and status mapping. Two poison originals did not stop a later revision finishing. No progress claim during a local database outage that prevents recording outcomes or claiming work.

HTTP tests cover confirmed 204, unconfirmed 202, retryable 503 and permanent 400 from the vector fake; gRPC `Unavailable` and `InvalidArgument` drive the Qdrant client through both engines. Qdrant request contents and `Completed`/`WaitTimeout`/other mapping were inspected only. The client can make two 5 s RPC attempts, with separate connection and reconnection time; 10 s is not a total cap. The hidden resend can write twice; stable point IDs make replay safe. Product code should set `.timeout()` explicitly.

Blocking permits stay held until the closure returns. Async adapters run on a private runtime with deadlines and cancellation. SIGTERM stops admission/dispatch, cancels outbound waits and bounds engine and main-runtime drains at 250 ms each. Cancellation and timeout do not prove a local write stopped; process exit is the barrier.

## Costs and limits

| Cost | Pipeline | Durare |
|---|---:|---:|
| Normal dependency-graph nodes including `spike` (prune `durare` and `sqlx` only for pipeline; features still unified) | 156 | 211 |
| Tables beyond the four vault tables | 0 | 10 Durare tables plus `_sqlx_migrations` |
| TCP listeners | 1 | 1 |
| Extra originals | None | A canonical copy per job workflow, including rejected inputs |

Engine-section line counts are not comparable: they omit the pipeline's persistence adapter and include Durare custody/status-specific integration. Durare materializes a pending recovery snapshot; parent memory also includes the full decoded submission. Axum's default 2 MiB JSON limit applies; peak memory and large batches were not measured.

Workflow inputs have no retention bound ([ADR 0015](../../docs/adr/0015-separate-source-identity-from-content.md)); a base64-encoded rejected input can be the only copy of its content. A deletion plan based only on vault tables misses it. [Forgetting](../../docs/adr/0025-limit-forgetting-to-managed-data.md) must quiesce affected work and cover engine inputs/history, vault and index. Durare's deletion API cascades history, but deletion was not tested and deleting the job removes its replay guarantee.

Single server/vault on macOS, loopback and synthetic originals. Multiple vaults would have separate engines/queues; their per-vault limits do not bound total embedder load. Not tested: multi-vault load, several servers on one DB, power loss, real Qdrant success or sustained load. Crash hooks bound application operations, not individual engine-internal SQLite writes.
