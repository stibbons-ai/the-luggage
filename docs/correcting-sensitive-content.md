# Correct sensitive content in a retained source

Planned V1 CLI workflow, not an in-place edit. Replacing a source removes its history. Export and verify everything you need to keep before confirming deletion.

1. If a credential was exposed, revoke or rotate it first. Deleting a copy does not revoke the credential.
2. Pause the relevant sync jobs. Correct or exclude the upstream original and check for other copies. V1 does not block a future submission of the same content.
3. Select the intended vault and source. Use the CLI to export the required content into a private local script. Keep raw text out of terminal output, shell history, logs and agent context. Remove the sensitive content and verify the corrected copy is complete and readable before proceeding.
4. Preview deletion of the entire affected source, including its revisions. Check the vault, source identity and affected items. Review independent facts and copies in other sources or vaults separately. Confirm the exact plan through the CLI and wait for deletion to finish.
5. Ingest the corrected content with the intended source identity. Verify acceptance and full search readiness. Check the replacement and its provenance before resuming sync. If ingestion fails, retain the corrected copy for retry.

This is not an atomic replacement. There is a gap between deletion and successful ingestion. Old backups and external snapshots may still contain the original. Before reopening a restored vault, reapply known deletions and verify the corrected content.
