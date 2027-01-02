# Bound ingestion batches and prefer interactive work

Status: Accepted; amends [ADR 0011](0011-drive-ingestion-from-durable-state.md), [ADR 0034](0034-adopt-durare-after-vault-acceptance.md) and [ADR 0036](0036-implement-scoped-hybrid-search.md).

Acceptance still takes custody of every original in one vault transaction. Extraction iterates memories from the retained original, outside the writer lock. Append at most 1,000 memories or 1 MiB of UTF-8 text including headings per transaction; one indivisible memory may exceed the byte limit. The iterator may hold the next memory while deciding whether it fits. Each extraction worker holds one original (at most 32 MiB), the parser's state and its batch. CommonMark builds parser state from the entire original; this does not bound parser memory to a single batch. These allocations are per worker, not per queued job.

Schema 7 stays unchanged. A lexically pending revision can hold a gapless prefix of memories with FTS entries. Commit the last batch, lexical readiness and any active-pointer change together, so Markdown replacements leave the prior revision searchable until publication and sessions expose only ready parts through the active revision. Ignore matching pending rows outside active state, not failed rows, dangling active pointers, or pending rows included in active state. Finish pending work with a compatible binary before downgrading. An older binary can mark a partial revision failed without removing its rows. Returning to a compatible binary alone does not repair it: searches matching those rows still fail with `storage_corrupt`. The retained original is intact; run `luggage job JOB_ID --retry-failed` with the compatible binary to recover.

An append checks the revision attempt, refuses a gap and writes only the missing suffix. When extraction resumes after a lost acknowledgement or restart, check that the saved prefix has no gaps and advance the deterministic extractor past it without writing it again. A damaged prefix is not published. A finished or superseded attempt stops. On extraction failure, remove the prefix from the end in bounded transactions, deleting FTS entries with the original indexed text. Mark both stages failed only when the last rows are gone; explicit retry of failed extraction starts empty. If interrupted before failure commits, the remaining prefix is still pending and the workflow may repeat extraction and cleanup.

Before taking the vault writer, an extraction batch, cleanup batch or semantic state write yields to outstanding submissions and failed-job retries for at most 250 ms. After checking the model and before each indexing embedding request, Ollama yields to in-flight query embeddings for at most two seconds, including before a probe and each singleton after a batch refusal. Query embeddings count from the start of their model check. Work already started is not interrupted; further contention at the writer or inside Ollama is outside this preference. No dedicated slots, job reordering, or latency guarantees. Search reads and status use separate vault connections.

Read pending jobs in 128-row pages by acceptance sequence during startup; deduplicate neighboring job IDs before reconciliation. Each page rescans all pending revisions, so startup work grows quadratically with the backlog. Admission stays closed until reconciliation completes; 80,000 pending revisions took roughly 12–15 seconds in total on the machine below. Durare 0.5.0 computes free local workers in `engine.rs::queue_dispatch_loop` and SQLite limits the candidate select before it claims rows in `sqlite.rs::dequeue_workflows`. Set the same cap on durable claims to count previous-process claims until Durare requeues them. Keep one job worker, two extraction workers and two indexing workers, including the existing execution bounds for recovered work. Once workflow rows are stored, the backlog remains on disk without a resident task for each queued workflow. As [ADR 0034](0034-adopt-durare-after-vault-acceptance.md) specifies, if Durare refuses a job's workflow row, the server retains one small start task with the job ID, not its content, until the start lands or the process stops. The number of these tasks can grow while Durare refuses starts.

## Release measurements

Apple M4 Max (Mac16,9, 128 GiB RAM), release build, fresh vaults, loopback test peers. Fake Ollama serializes requests with 40 ms service time. RSS samples only the server process every 50 ms; it excludes fake peers and the test harness. For the backlog runs, sample from before the first corpus submission to SIGKILL, and again from spawning the restarted process through final checks. Run one wave of client probes before releasing the two held indexing workers and start the remaining waves concurrently with their release. Drain time runs from release to the first SQLite observation that all corpus jobs are ready in both stages (10 ms polling); it does not wait for probe jobs or serial receipt checks.

Markdown rows measure submit to observed lexical readiness, not vector indexing. The largest original is 27,150,336 bytes; JSON newline escapes bring the request to just under the 32 MiB wire limit. Latencies are milliseconds, nearest rank, with no passing thresholds.

| Workload | Samples per operation | Initial server peak RSS (MiB) | Restarted server peak RSS (MiB) | Release to corpus ready (s) | Throughput |
|---|---:|---:|---:|---:|---:|
| 24 jobs | 32 | 67.8 | 71.5 | 2.837 | 8.46 jobs/s |
| 96 jobs | 32 | 70.3 | 71.7 | 14.666 | 6.55 jobs/s |
| 200,000 sections | 59 | 139.3 | — | — | 74,796 sections/s |
| 1,600,000 sections | 498 | 625.0 | — | — | 65,183 sections/s |

| Workload | Operation | p50 | p95 | p99 | Max |
|---|---|---:|---:|---:|---:|
| 24 jobs | Lexical | 2.32 | 4.15 | 4.17 | 4.17 |
| | Hybrid | 50.12 | 129.11 | 131.12 | 131.12 |
| | Status | 1.55 | 2.55 | 2.68 | 2.68 |
| | Submission | 8.42 | 28.91 | 46.92 | 46.92 |
| 96 jobs | Lexical | 1.36 | 4.64 | 52.48 | 52.48 |
| | Hybrid | 47.84 | 129.95 | 130.33 | 130.33 |
| | Status | 1.01 | 2.86 | 4.54 | 4.54 |
| | Submission | 8.33 | 31.53 | 34.14 | 34.14 |
| 200,000 sections | Lexical | 0.64 | 1.19 | 1.54 | 1.54 |
| | Hybrid | 44.48 | 45.36 | 45.79 | 45.79 |
| | Status | 0.38 | 0.64 | 0.69 | 0.69 |
| | Submission | 10.30 | 21.85 | 37.44 | 37.44 |
| 1,600,000 sections | Lexical | 0.69 | 1.20 | 1.42 | 4.14 |
| | Hybrid | 44.59 | 45.57 | 47.76 | 50.14 |
| | Status | 0.38 | 0.51 | 0.69 | 1.23 |
| | Submission | 11.57 | 38.03 | 175.41 | 609.34 |

The fourfold backlog increase raised peak RSS by 2.4 MiB in the initial process and 0.14 MiB in the restarted process. Each backlog original is about 50 bytes, so this comparison cannot show whether originals are kept in memory. Queued workflows carry job or revision IDs, not originals. These samples do not establish an RSS ceiling.

The unmodified baseline (`185eeaf84cfd2653aab8adfc81d6fd224798f9c3`) was measured in a separate run. It reached lexical readiness faster: 133,800 and 135,807 sections/s, respectively. Worst observed submission was 1,329.56 ms against 37.44 ms at 200,000 sections; at 1.6 million it hit a 10,003.19 ms deadline against 609.34 ms without error. These are sample maxima, not guaranteed upper bounds. The single long baseline write also suppresses the number of samples that can finish before extraction completes (4 and 12).

```sh
for size in 24 96; do
  LUGGAGE_LOAD_JOBS=$size cargo test --release --locked -p the-luggage --test server measure_server_ingestion_load -- --ignored --nocapture
done
base=$(mktemp -d)
git archive 185eeaf84cfd2653aab8adfc81d6fd224798f9c3 | tar -xf - -C "$base"
cargo build --manifest-path "$base/Cargo.toml" --release --locked -p the-luggage --bin luggage
for size in 200000 1600000; do
  LUGGAGE_LOAD_SECTIONS=$size cargo test --release --locked -p the-luggage --test server measure_server_ingestion_load -- --ignored --nocapture
  LUGGAGE_LOAD_BINARY="$base/target/release/luggage" LUGGAGE_LOAD_SECTIONS=$size cargo test --release --locked -p the-luggage --test server measure_server_ingestion_load -- --ignored --nocapture
done
```

Source: [Issue #11](https://github.com/stibbons-ai/the-luggage/issues/11) and [ADR 0027](0027-prioritize-concurrent-progress-over-latency-targets.md).
