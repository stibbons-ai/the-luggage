# Retry failed source revisions

Status: Accepted; amends [ADR 0034](0034-adopt-durare-after-vault-acceptance.md) and [ADR 0035](0035-confirm-semantic-indexing-before-success.md).

A source fails if either readiness stage fails and succeeds only when both are ready. A job stays `accepted` while any source is pending. With none pending, the job is `succeeded` if all sources succeeded, `failed` if all failed, or `partially_succeeded` otherwise. Keep the receipt at schema version 1 and identify each failure using the source's stage values. Lookup succeeds even for a failed job.

Expose an opt-in `retry_failed` boolean on `luggage_job` and `--retry-failed` on `luggage job`. Use the retained originals; another ingestion submission never resets failure. In one vault transaction, reset only failed stages of revisions in the job and increment their retry counts. Failed extraction resets both stages; failed indexing preserves lexical readiness, memories and the active revision. Return the post-reset receipt. The same revision is shared across jobs. A repeated retry leaves pending and ready revisions untouched and writes nothing if no revision failed.

For retry count `k > 0`, use `revision-<id>-retry-<k>` and `semantic-<id>-retry-<k>`. The first run keeps the old IDs. A failure can commit before the engine checkpoints it; a distinct run can start without waiting for or deleting the previous run. Vault writes check their attempt as well as readiness; vector point IDs do not change. After commit, use the same persistent start loop to start the revision workflow. It skips extraction when only indexing failed and starts its semantic child. Do not restart the job workflow; its fan-out keeps first-run IDs for deterministic replay.

Startup uses the stored retry count. It repairs retries directly even if a job's own workflow has finished or is missing. After extraction, it repairs the semantic workflow directly, even if a revision workflow already checkpointed the child start. For first attempts, consult the job workflow only when extraction is pending. Refuse startup for an unfinished workflow with a different application version or a workflow with an unexpected name, including finished rows with an unexpected name. Known-name `SUCCESS` and `ERROR` rows of another version do not block startup. No workflow migration; the application version remains `luggage-v1`.

Vault schema 6 adds a non-negative retry count defaulting to zero. Refuse older vaults and recover by replaying retained originals, including from schema 5. Migration is tracked by [issue #30](https://github.com/stibbons-ai/the-luggage/issues/30).

Source: [Issue #10](https://github.com/stibbons-ai/the-luggage/issues/10).
