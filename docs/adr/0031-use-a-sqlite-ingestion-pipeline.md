# Use a SQLite ingestion pipeline

Status: Proposed; amends [ADR 0014](0014-validate-source-revision-workflows-before-selecting-durare.md).

Use a purpose-built pipeline, not Durare. Keep one independently recoverable workflow per source revision, grouped by ingestion job. Commit originals, job membership and due work together in the vault. Each local step commits its outcome and next due work together. Use a single bounded dispatcher per vault, version pending work explicitly and verify completion against the expected revision set. Recompute unpublished embeddings and replay unknown upsert outcomes under stable point IDs.

Keep application ports synchronous. Tokio HTTP handlers call them on bounded blocking workers. Async clients use a private runtime with per-call deadlines and shutdown cancellation; no port runs a nested executor. On SIGTERM, stop accepting connections and dispatching work, cancel outbound calls and stop without draining incomplete HTTP requests. Require exit within two seconds with stalled peers in the process test; recover unfinished work on the next launch.

Durare can checkpoint a step and its local effects together, but its SQLite enqueue uses a separate commit from vault acceptance. Recovering a job stranded between those commits in the tested design needs another durable dispatcher. The pipeline avoids that boundary but owns version compatibility, retry policy and operator-visible failures. No guarantee for concurrent servers over one vault database or for power loss is established by this decision.

Source: [Workflow engine and sync bridge spike](../../spikes/4-workflow-engine/FINDINGS.md).
