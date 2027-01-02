# Bound ingestion batches and prefer interactive work

Status: Accepted; amends [ADR 0011](0011-drive-ingestion-from-durable-state.md), [ADR 0034](0034-adopt-durare-after-vault-acceptance.md) and [ADR 0036](0036-implement-scoped-hybrid-search.md).

Acceptance still takes custody of every original in one vault transaction. Extraction iterates memories from the retained original, outside the writer lock. Append at most 1,000 memories or 1 MiB of UTF-8 text including headings per transaction; one indivisible memory may exceed the byte limit. The iterator may hold the next memory while deciding whether it fits. Each extraction worker holds one original (at most 32 MiB), the parser's state and its batch. CommonMark builds parser state from the entire original; this does not bound parser memory to a single batch. It does not scale with the job backlog.

Schema 7 stays unchanged. A lexically pending revision can hold a gapless prefix of memories with FTS entries. Commit the last batch, lexical readiness and any active-pointer change together, so Markdown replacements leave the prior revision searchable until publication and sessions expose only ready parts through the active revision. Ignore matching pending rows outside active state, not failed rows, dangling active pointers, or pending rows included in active state. A binary without this decision treats matching partial rows as corruption; finish pending work with a compatible binary before downgrading.

An append checks the revision attempt, refuses a gap and writes only the missing suffix. After a lost acknowledgement or restart, read the saved prefix length and advance the deterministic extractor past it without writing it again. A finished or superseded attempt stops. On extraction failure, remove the prefix from the end in bounded transactions, deleting FTS entries with the original indexed text. Mark both stages failed only when the last rows are gone; explicit retry of failed extraction starts empty. If interrupted before failure commits, the remaining prefix is still pending and the workflow may repeat extraction and cleanup.

Before taking the vault writer, an extraction batch, cleanup batch or semantic state write yields to outstanding submissions and failed-job retries for at most 250 ms. Before sending the next indexing embedding request, yield to in-flight query embeddings for at most two seconds. Work already started is not interrupted; further contention at the writer or inside Ollama is outside this preference. No dedicated slots, job reordering, or latency guarantees. Search reads and status use separate vault connections.

Read pending jobs in 128-row pages by acceptance sequence during startup; deduplicate neighboring job IDs before reconciliation. Durare 0.5.0 computes free local workers in `engine.rs::queue_dispatch_loop` and SQLite limits the candidate select before it claims rows in `sqlite.rs::dequeue_workflows`. Set the same cap on durable claims to count previous-process claims until Durare requeues them. Keep one job worker, two extraction workers and two indexing workers, including the existing execution bounds for recovered work.

## Release measurements

Apple M4 Max (Mac16,9, 128 GiB RAM), release build, fresh vaults, loopback test peers. Fake Ollama serializes requests with 40 ms service time. RSS samples only the server process every 50 ms; it excludes fake peers and the test harness. Latencies are milliseconds, nearest rank, with no passing thresholds. Backlog samples begin with two blocked indexing workers after SIGKILL and restart; one overlapping wave runs before release and the remaining waves while the backlog drains. Markdown rows measure lexical throughput only; waiting for a vector index with 1.6 million chunks is a different workload. The largest original is 27,150,336 bytes; JSON newline escapes bring the request to just under the 32 MiB wire limit.

| Workload | Samples per operation | Server peak RSS (MiB) | Throughput |
|---|---:|---:|---:|
| 24 jobs | 32 | 70.6 | 4.91 jobs/s |
| 96 jobs | 32 | 74.0 | 13.89 jobs/s |
| 200,000 sections | 69 | 141.1 | 62,476 sections/s |
| 1,600,000 sections | 498 | 628.2 | 65,687 sections/s |

| Workload | Operation | p50 | p95 | p99 | Max |
|---|---|---:|---:|---:|---:|
| 24 jobs | Lexical | 2.31 | 4.03 | 4.96 | 4.96 |
| | Hybrid | 49.25 | 128.78 | 131.92 | 131.92 |
| | Status | 1.47 | 2.34 | 2.49 | 2.49 |
| | Submission | 6.92 | 32.22 | 87.27 | 87.27 |
| 96 jobs | Lexical | 2.47 | 5.30 | 55.22 | 55.22 |
| | Hybrid | 86.48 | 131.89 | 185.40 | 185.40 |
| | Status | 1.27 | 2.74 | 5.20 | 5.20 |
| | Submission | 6.44 | 31.67 | 49.87 | 49.87 |
| 200,000 sections | Lexical | 0.65 | 1.14 | 1.19 | 1.19 |
| | Hybrid | 44.07 | 44.91 | 45.20 | 45.20 |
| | Status | 0.34 | 0.50 | 0.53 | 0.53 |
| | Submission | 11.76 | 60.15 | 100.87 | 100.87 |
| 1,600,000 sections | Lexical | 0.72 | 1.30 | 1.44 | 4.20 |
| | Hybrid | 44.16 | 45.19 | 47.29 | 49.64 |
| | Status | 0.36 | 0.48 | 0.59 | 1.72 |
| | Submission | 11.35 | 36.73 | 182.75 | 524.13 |

The unmodified baseline (`185eeaf84cfd2653aab8adfc81d6fd224798f9c3`) spent less time writing overall: 133,800 and 135,807 sections/s, respectively. Worst observed submission was 1,329.56 ms against 100.87 ms at 200,000 sections; at 1.6 million it hit a 10,003.19 ms deadline against 524.13 ms without error. These are sample maxima, not guaranteed upper bounds. The single long baseline write also suppresses the number of samples that can finish before extraction completes (4 and 12). A fourfold backlog increase changed the measured RSS peak by 3.4 MiB; two peaks do not establish an RSS ceiling.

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
