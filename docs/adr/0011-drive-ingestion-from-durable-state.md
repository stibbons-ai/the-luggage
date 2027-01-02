# Drive ingestion with events, recover from current state

Status: Amended by [ADR 0034](0034-adopt-durare-after-vault-acceptance.md) and [ADR 0040](0040-bound-ingestion-batches-and-prefer-interactive-work.md).

Use typed events for ingestion, not event sourcing. In one local transaction, record a completed step and the follow-up work it requires (transactional outbox). A missed wake-up must not lose work. Keep the workflow version on each job; migrate incompatible pending work or block it visibly. This decision does not select a workflow engine.

Handlers may run more than once. Give each logical effect a stable identity independent of delivery attempt and batch order. Track progress by source and, where needed, by chunk. Batch execution must preserve individual outcomes. A remote write and its local acknowledgement are not one atomic operation: reconcile or replay idempotently after an interruption.

Bound concurrency per stage and keep the backlog durable rather than loading it into memory. In V1 prefer interactive work when dispatching the next bounded batch; do not reserve dedicated capacity. Verify that search stays responsive under sustained ingestion and that background work still progresses.

Source: Daniel, design interview, 2026-12-23, round 9, accepted Q58, Q60–Q62, Q64 and Q66, qualified Q65: “Priorisierung ja” and “Reservierung kommt mir zu viel vor für eine Version 1.” Q59 remains open pending Durare evaluation.
