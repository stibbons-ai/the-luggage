# Workflow engine and sync bridge spike

**Proposed choice:** Durare 0.5.0 on SQLite because [ADR 0014](../../docs/adr/0014-validate-source-revision-workflows-before-selecting-durare.md) prefers it unless the guarantees need a second scheduler. The dependency footprint, table count, SQLite version and audit, submission timings and recovery without restart all favour the pipeline. **Reading for Daniel to confirm:** a second scheduler is an application-owned loop or timer that finds and dispatches due work beside the engine. A retry delay passed to a native Durare queue and a supervisor restarting the server do neither. If any application code that decides when to retry counts, ADR 0014 selects the pipeline. See [proposed ADR 0031](../../docs/adr/0031-use-durare-for-source-revision-workflows.md).

## Reproduce

From `spikes/4-workflow-engine/` on macOS with Rust 1.100.1:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --locked
cargo tree --locked -p contract -e normal
```

The [process suite](spike/tests/recovery.rs) compares four distinct executable digests: base, compatible rebuild, changed history, and compatible rebuild of the changed history. In a full `cargo test`, tests that start the shared test binary directly may run the changed-history variant instead of base, and can rarely fail while a variant build replaces that file. Rerun a spawn failure before treating it as a defect. The affected tests passed in isolation on base in independent review runs (not committed). The suite restarts against the same SQLite file after SIGKILL or SIGTERM; the fake peers survive in the test process. Run the server with `--engine durare|pipeline`, `--db`, `--embedder` and `--vectors`; `--qdrant` selects the real client. Durare's `--version default` and `--version unpatched` are negative controls.

## Results

| Property | Evidence on both engines unless noted |
|---|---|
| P1. Recover exact accepted revisions in tested scenarios, except [Durare's accepted full-disk limit](#full-disk-limit) | SIGKILL at application checkpoints across separately rebuilt binaries; revision counts and order vary. Both engines finish exact sets after a truncated embedder reply or an injected publication open fault. In the write-lock tests the pipeline finishes in process; Durare exits on failed live recovery or a failed launch sweep and finishes after restart. After a lost live claim, Durare exits with code 1 before a full blocking stderr pipe drains, or with no stderr reader, and finishes after restart. Both engines finish with stdout closed or its pipe full (blocking or nonblocking), or with a full blocking stderr pipe. Restart also completes publication that was still retrying with faulted stdout. Durare requeues extraction after an injected transaction-body open fault and refuses to launch under a different recovery identity. Durare recovers parent and child work past the default cap; terminal job failure reports only unscheduled revisions. |
| P2. No logical duplicates | Exact originals, memories and vectors by point ID; replay and concurrent changed-input 409. Lost upsert acknowledgement produces two physical writes of point 10, one each of 11 and 12; exactly three logical points. |
| P3. No stored sentinel vector | Scan raw database and WAL/rollback journal when present, all text/blob/real cells, and decoded Durare `DBOS_JSON` payloads. Raw scans include base64 inner fragments for all three alignments. Scan failure, retry, kill and completion histories. Controls detect f32/f64/decimal needles and a real Durare vector checkpoint in its decoded row, WAL and checkpointed DB. Not a proof for arbitrary encodings. |
| P4. Overlapping synchronous ports | Search/status/new acceptance work while both publication slots stall. Reads progress with all four submit permits held; excess submits get retryable 503/NotApplied. On both engines a one-revision job returned 200 and completed while a batch was held after custody commit (during Durare fan-out). Both engines extracted five revisions and indexed the three healthy ones while two retried; with immediate connection refusal all eight revisions became lexical before healing. Direct synchronous invocation starves the one-thread executor in the negative control. |
| P5. Bounded shutdown and recovery | Exit within two seconds with stalled embeddings, upserts and half-sent inbound bodies (`100 Continue` observed); Durare also under stalled acceptance. Restart compares exact sets. Real Qdrant client: outer 400 ms deadline against a TCP blackhole; separate shutdown case with 30 s outer deadline. |
| P6. Isolated contracts | Standalone workspace. An automated test checks the locked `cargo tree` for `contract` across normal edges, all features and all targets; only Serde and its derive closure are allowed. No engine, SQL, HTTP or runtime types in contracts; no product crate changes. |

## Custody and upgrades

Pipeline stores originals, membership and runnable stage together. Durare queues `job-<request>` with canonical originals, then attempts to commit originals and membership with the native transaction checkpoint. The job reports success after fan-out, subject to the [full-disk limit](#full-disk-limit). This amends ADR 0014: each revision gets an extraction workflow (`revision-<id>`) and a chain of publication workflows (`publish-<id>-<20-digit attempt>`). Child insertion and its parent's start checkpoint are separate commits; replay with stable IDs closes the gap without an application dispatcher.

A one-second observation deadline returns retryable 504/unknown without canceling the parent; retry the same ID and content after a timeout. Do not assume every 404 is temporary. In independent review runs (not committed), a permanent storage error consumed the Durare ID: after schema repair, the same request still returned 503 even after restart, and status stayed 404. A new ID worked; the pipeline returned 200 for the original ID. No acknowledged job was lost in this case; the suite does not cover storage failure on submit. Ownership conflict or changed input returns 409; a Durare job rejected for ownership conflict retains its ID.

Canonical validation returns 400 with a structured error body (tested). Independent review runs (not committed) confirmed the untested Axum rejections, which lack that body: malformed JSON returns 400, wrong JSON shape returns 422, and bodies above Axum's default 2 MiB limit return 413.

Both engines use WAL (observed) and `synchronous=FULL` (asserted on write connections) for custody; Durare's stock provider uses `NORMAL`. The Durare pool has five connections, foreign keys and a 5 s busy timeout. The spike leaves macOS `fullfsync` off; the product writer sets it to `ON` and tests that setting.

Default executable-derived versioning stranded old pending work while new work completed. Pinning covers all three workflow types; guard modified history with `ctx.patch`. The spike refuses to launch Durare if `DBOS__APPVERSION` or `DBOS__VMID` changes the resolved `luggage-v1` or `local` respectively; the `default` negative control opts out of version pinning only. Unpatched replay after indexing reports failure, never completion. The pipeline stores a stage version per revision and marks a pending revision with a newer version failed. Rolling back to an older binary with incompatible pending history can permanently fail accepted revisions on both engines; status reports the failures. Durare's startup migrations bypass [ADR 0028](../../docs/adr/0028-distribute-a-standalone-client-and-server-binary.md)'s approval gate; old binaries refuse newer schemas (inspection only). Review migrations on each version bump.

Durare defaults to a 100-recovery cap; set `i32::MAX`, its counter limit, so operational restart counts do not park work. Pipeline has no restart cap. Either engine can retry process-crashing work on every restart. A panic that escapes the Durare workflow handler parks accepted work under automatic recovery (`ParkAfterPanic`); a panic inside `ctx.step` can be checkpointed as an error. A blocking-worker panic returns a retryable join error, confirmed only in independent review runs (not committed). Product workflows must not use panicking print macros. Manual `resume_workflow` can requeue parked work and is a no-op for `ERROR` (source inspection, not tested).

### Full-disk limit

Durare can return HTTP 200 for jobs that disappear on restart after a transient full disk. Daniel accepted this exception to P1 for V1 home use; the spike has no fix. SQLite can roll back on its own; when SQLx 0.8.6's subsequent `ROLLBACK` fails, its transaction depth stays at one. Later rollbacks operate on a savepoint and can leave an outer transaction and write lock open. A reported commit can release a savepoint without persisting the job. The process does not exit, so a supervisor does not restart it. Other SQLite auto-rollbacks (I/O, out of memory) may expose the same bug; not tested.

Independent review runs (not committed) filled a small disk image for 0.5–3 s. Durare lost acknowledged jobs in 3 of 9 runs (1 of 42, 61 of 106, 67 of 108); the write lock remained held in 4 of 9. One run also ended with 13 workflows in `ERROR`, none belonging to acknowledged jobs; not investigated. The pipeline lost none of 1,261 acknowledged jobs in six runs. Stock Durare 0.5.0 has the same exposure by inspection; its write lock remained held in 4 of 12 runs, with no observed loss of acknowledged jobs.

For product adoption, build the pool with `from_pool` and add `.after_release(|c, _| Box::pin(async move { Ok(!sqlx::Connection::is_in_transaction(c)) }))` to `SqlitePoolOptions`. Add a deterministic regression with a one-connection pool and `PRAGMA max_page_count`: hit full, insert, attempt a duplicate key, then insert again and verify persistence. With the hook, six independent review runs (not committed) lost none of 951 acknowledged jobs. SQLx 0.9.1 fixes the depth defect; Durare 0.5.0 requires `sqlx ^0.8`.

## Progress and failure policy

Durare has four acceptance workers, matching submit permits, and two each for extraction and publication. The five-connection pool handled the tested overlap; queue workers do not hold connections while waiting on remote peers. Native delayed publication attempts release their slots during backoff. Each retry retains a workflow row and two operation rows; replay per attempt stays bounded, total history grows linearly. The pipeline stores the next due time and a counter. Use a longer production backoff cap than the spike's 30/120 ms.

Durare's separate queues let lexical extraction progress during stalled publication. The pipeline shares two slots as a spike shortcut; separate per-stage limits were not built, so this result is not a reason to choose Durare. Durare reports indexed only after successful extraction, vault stage 3 and terminal success of the latest publication attempt.

**Open decision: ingestion write ownership and status source.** The product path merged in #37 already uses `IngestionStore::submit` to commit originals, job and membership in one transaction and return a receipt. Two shapes:

1. Durare owns acceptance as in the spike, replacing that path. Current pre-commit disk-full errors are permanent/NotApplied (commit errors are already retryable/Unknown); the spike treats disk full as retryable/Unknown. Today a new receipt follows commit; with queued acceptance, status can return 404 while the job awaits custody. The spike writes through `durare::Tx` and joins `workflow_status`. An adapter on a separate connection cannot share its checkpoint. `transaction_on` with `system_datasource()` can supply the native connection (Durare 0.5.0 `context.rs:1386–1397,1437`). Independent review runs (not committed) demonstrated commit and rollback through a small synchronous trait and an `unsafe` shared SQLite handle, with a per-transaction adapter that ran synchronous SQL on an async worker. The spike's ports (`save_memories`, `record_publication`, `mark_indexed`) were not used.
2. Keep the port and start ID-only Durare workflows after commit. If receipt waits for starts, repeating the request closes the crash gap; without a repeat, a startup scan or outbox is needed and may count as a second scheduler. Not built or tested. [INFERENCE] This keeps acknowledgement of originals outside Durare's pool.

Idempotent port calls in ordinary workflow steps were not tested.

Both engines classify SQLite by primary result code: busy, locked, out of memory, I/O, full, cannot open and WAL protocol are retryable with unknown effect. Constraint, schema, corruption, not-a-database and read-only stay permanent at the application SQL boundary. Durare 0.5.0 natively retries SQLite busy and locked (including extended codes) and SQLx `Io`, `PoolClosed` and `PoolTimedOut` without a limit in live transactions. The spike needs `Error::RecoveryRequired` for the other listed environmental SQLite errors and SQLx `WorkerCrashed`; its `vault_transaction` also wraps the three natively retryable SQLx variants unnecessarily. The wrapper is a Durare integration cost: in independent review runs (not committed), stock Durare ended workflows as `ERROR` on "cannot open" and in one of two "disk full" cases. The spike tests real `CANTOPEN` at publication open and, for Durare, via `ATTACH` after extraction writes; exact sets prove rollback and replay. An injected SQLx `WorkerCrashed` also rolls back, reclaims and commits. A new request ID does not reset a permanently failed revision (inspection only). [ADR 0010](../../docs/adr/0010-separate-ingestion-acceptance-from-success.md) still requires retry identity, stage reset and status mapping for failed sources. Poisoned writes did not stop later revisions.

No ingestion progress is claimed while a database outage prevents writes or claims. The pipeline resumes in process after repair (long outage observed in review; regression covers a shorter lock). Durare's unlimited live transaction retry does not cover step results, child starts or claims. An interrupted run gets at most eight failed live claim attempts (about 64 s from locking to exit in a review run; eight writes plus exponential backoff in Durare 0.5.0 `engine.rs:2810–2894`). The launch sweep stops on its first claim error (about 5 s for one blocked claim, from the SQLite busy timeout and the single `UPDATE` in `sqlite.rs:1530–1565`; not a startup bound). On these events or a lost live claim, the spike signals a non-zero exit via bounded shutdown. Diagnostics may be dropped: independent bounded stdout and stderr queues keep stream errors and backpressure from failing or stalling accepted work. The suite does not fill the 256-line diagnostics queue. Dropping lines when it is full was checked only in uncommitted review runs (400 revisions with both pipes unread, both engines). After shutdown, the recovery exit uses one shared 100 ms drain deadline for both streams, not a hard wall-clock limit (103–110 ms measured with both pipes blocked). A lost claim during the launch sweep is logged only at DEBUG (`engine.rs:2761–2765`) and not detected by the spike; demonstrated with an artificial trigger, no natural cause found with one server. Operator SIGTERM can win and exit 0. The regressions observe exit and exact completion after restart. The server can print `ready` before the launch sweep fails; readiness does not prove recovery. Without a supervisor one long lock can leave the server stopped; [ADR 0028](../../docs/adr/0028-distribute-a-standalone-client-and-server-binary.md) provides only a documented launchd example, not automatic installation. A supervisor must restart on early exit with backoff. Whether the interruption fits ADR 0014 and [ADR 0027](../../docs/adr/0027-prioritize-concurrent-progress-over-latency-targets.md) is part of Daniel's decision.

On every Durare upgrade run `durare_exits_after_exhausting_recovery_claims`, `durare_exits_after_losing_recovery_claim` and `durare_exits_when_launch_recovery_cannot_claim`. These cover detected claim failures, not the full-disk limit. No guarantee for a caught panic, recovery-counter overflow, external workflow state changes or a lost dequeue-commit reply indistinguishable from ordinary contention. In-process `recover()` requires every selected run to have stopped.

Both engines recover after an embedder response is cut mid-body (short content length, truncated chunked or close-delimited partial JSON). A fully delivered body ending at JSON EOF, such as `[` or `[0.1`, is also truncated even when HTTP framing is intact. Both engines retry it without a limit, releasing the publication slot between attempts; each Durare retry grows history. Non-EOF JSON decode errors, including syntax errors such as `[0,]`, are terminal. HTTP tests cover confirmed 204, unconfirmed 202, retryable 503 and permanent 400 from the vector fake; gRPC `Unavailable` and `InvalidArgument` drive the Qdrant client through both engines. Qdrant request contents and `Completed`/`WaitTimeout`/other mapping were inspected only. The client can make two 5 s RPC attempts, with separate connection and reconnection time; 10 s is not a total cap. The hidden resend can write twice; stable point IDs make replay safe. Product code should set `.timeout()` explicitly.

Peer HTTP 4xx other than 408 and 429, 3xx (redirects are disabled), and gRPC codes such as `NotFound`, `Unauthenticated` and `PermissionDenied` fail the revision permanently, even if the peer is only temporarily misconfigured. Decide which to retry in the product alongside ADR 0010's retry of failed sources. The HTTP peer client honors `HTTP_PROXY` and `ALL_PROXY` even for local peers unless excluded, so source text can reach a proxy; set an explicit product proxy policy.

The embedder client accepts any JSON array of numbers as a vector and does not limit the reply size. In independent review runs (not committed), empty, wrong-length and overflowing vectors were reported indexed with the fake store, and an endless reply grew memory to about 2.5 GB within the 400 ms deadline. Product code must check vector length and finite values and cap the reply size.

The suite does not verify the pipeline's retry delay, the bridge fallback timeout, the shutdown guards that leave attempts unrecorded, or peer HTTP 408, 429, 504 and redirect handling. It also does not exercise every permanent peer-error mapping; gRPC `NotFound`, `Unauthenticated` and `PermissionDenied` are untested. Also untested: an embedder that accepts a request and closes before replying (recovered in independent review runs, not committed), status reading the latest rather than the first publication attempt, exit when the pipeline dispatcher fails, the foreign-key settings and the search limit of 100.

Blocking permits stay held until the closure returns. The main Tokio runtime uses two async workers and up to 11 blocking workers; the private adapter runtime uses one async worker. A fifth simultaneous read gets 503 even with no ingestion; choose a product limit or bounded wait. [ADR 0011](../../docs/adr/0011-drive-ingestion-from-durable-state.md)'s interactive-work priority was not tested. After startup, SIGTERM stops admission and dispatch and cancels outbound waits; the stalled-peer tests prove a two-second total bound. Cancellation and timeout do not prove a local write stopped; process exit is the barrier. Startup does not handle SIGTERM promptly: it took 21 seconds in a review run with Durare's database write-locked.

## Costs and limits

| Cost | Pipeline | Durare |
|---|---:|---:|
| Normal dependency-graph nodes including `spike` (prune `durare` and `sqlx` only for pipeline; features still unified) | 156 | 211 |
| Tables beyond the four vault tables | 0 | 10 Durare tables plus `_sqlx_migrations` |
| TCP listeners | 1 | 1 |
| Extra originals | None | A canonical copy per job workflow, including rejected inputs |

Durare 0.5.0 holds both spike engines at `libsqlite3-sys` 0.30.1 and bundled SQLite 3.46.0. The product uses `rusqlite` 0.44.0, `libsqlite3-sys` 0.41.0 and SQLite 3.55.0. Adding `durare = "=0.5.0"` to the product fails resolution: `package libsqlite3-sys links to the native library sqlite3, but it conflicts with a previous package`. Adoption today requires reverting merged storage to `rusqlite` 0.32.1 (two manifest pins and one diagnostic-code line); workspace tests and Clippy passed after that downgrade in independent review runs (not committed). A future Durare on SQLx 0.9.1 could reach fixed SQLite, but `sqlx-sqlite` still requires `libsqlite3-sys <0.41`, limiting `rusqlite` to 0.43 or older.

CI audits the product, not the spike. At the older pin, the required product dependency audit fails on [RUSTSEC-2026-0459](https://rustsec.org/advisories/RUSTSEC-2026-0459.html); the spike's manual `cargo-deny` 0.22.3 run (`--locked check advisories`) reported `advisories FAILED`. The advisory requires opening a crafted database and WAL pair and is fixed in SQLite 3.54.0, bundled by `libsqlite3-sys` 0.39.0. SQLite 3.46.0 also lacks the [WAL-reset corruption fix](https://sqlite.org/wal.html#the_wal_reset_bug) from 3.51.3; rare, but the design uses several connections on one WAL file. A reviewed `deny.toml` ignore only suppresses the audit finding; it does not patch SQLite. Linking a patched system SQLite requires `LIBSQLITE3_SYS_USE_PKG_CONFIG=1` at build time, including source installs, and does not clear the lockfile audit. The pipeline alone need not carry Durare's SQLx constraint.

The product licence check also fails with Durare: in an independent review run (not committed), `cargo-deny` 0.22.3 rejected seven licence entries in `foldhash`, `ring`, `rustls-webpki`, `untrusted` and `webpki-roots` (Zlib, ISC, CDLA-Permissive-2.0).

As of 2026-12-26 Durare has ten releases since 2026-07-11, breaks compatibility in 0.x minor releases, and has one crates.io owner who authored 536 of 538 commits; the spike depends on its log wording and levels for recovery detection and on private tables for status.

If the pipeline cannot persist a retry, it can publish again on the next tick without backoff: independent review runs (not committed) counted 42 embedding calls instead of 6 during an 8 s lock. Durare materializes a pending recovery snapshot and each parent holds its decoded submission; peak memory was not measured.

The original release timings used an uncommitted driver with `fullfsync=OFF`, weaker durability than the product. Apple M4 Max, healthy loopback fakes, fresh vault each run; the small request started 50–52 ms after the batch. Times measure responses, not ingestion completion; load is the one-minute average sampled before each pair.

| Engine | Batch revisions | Runs | Batch response (ms) | One-revision response (ms) | One-revision 504s | Load |
|---|---:|---:|---|---|---:|---:|
| Pipeline | 5,000 | 10 | 200: 22–25 | 200: 0.9–1.0 | 0 | 9.3 |
| Pipeline | 10,000 | 10 | 200: 43–47 | 200: 0.8–2.5 | 0 | 9.3 |
| Durare | 1 | 20 | 200: 102–105 | 200: 101–105 | 0 | 9.3–9.8 |
| Durare | 5,000 | 20 | 504: 1,002–1,016 (all) | 200: 203–947; 504: 1,001–1,015 | 6 | 12.0–13.5 |
| Durare | 10,000 | 20 | 504: 1,003–1,028 (all) | 200: 363–986; 504: 1,001–1,003 | 8 | 9.8–11.5 |

Independent review runs (not committed) also observed small-request 504s in 9 of 24, 8 of 24, 14 of 40 and 11 of 22 large-batch trials at loads of 6–11; no fixed rate is claimed. In separate release runs of `durare_healthy_job_needs_no_recovery_claims`, 200 healthy revisions took 6.67 s with 100 reclaims before passing busy and locked through, versus 3.95 s and zero reclaims after.

Independent review runs (not committed) used the same release binary with only `fullfsync` changed: small request 50 ms after batch, load 4.5–13.5.

| Engine | Batch revisions | `fullfsync` | Runs | Batch 504s | Small-request 504s |
|---|---:|---|---:|---:|---:|
| Durare | 100 | off | 10 | 0 | 0 |
| Durare | 25 | on | 5 | 0 | 1 |
| Durare | 50 | on | 5 | 0 | 3 |
| Durare | 75 | on | 5 | 0 | 3 |
| Durare | 100 | on | 10 | 6 | 8 |
| Durare | 200 | on | 5 | 5 | 5 |
| Pipeline | 5,000 | on | 5 | 0 (54–63 ms) | 0 (11–25 ms) |

**Open decision: maximum job size.** With product durability, timeouts appeared at 25–100 Durare revisions, not just at thousands; the exact onset is uncertain. Measure again with `fullfsync=ON` before choosing a limit.

Workflow inputs have no retention bound ([ADR 0015](../../docs/adr/0015-separate-source-identity-from-content.md)); a base64-encoded rejected input can be the only copy of its content. A deletion plan based only on vault tables misses it. [Forgetting](../../docs/adr/0025-limit-forgetting-to-managed-data.md) must quiesce affected work and cover engine inputs/history, vault and index. Durare's deletion API cascades history, but deletion was not tested and deleting the job removes its replay guarantee.

Single server/vault on macOS, loopback and synthetic originals. Multiple vaults would have separate engines/queues; their per-vault limits do not bound total embedder load. Not tested: multi-vault load, several servers on one DB, power loss, real Qdrant success or sustained load. Crash hooks bound application operations, not individual engine-internal SQLite writes.
