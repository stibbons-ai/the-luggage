# Separate durable ingestion acceptance from search readiness

CLI and MCP submit persistent jobs through the same asynchronous path, even for one file. Waiting observes the job; losing the connection does not cancel it. A client creates a request ID before sending data. Repeating the same request returns the same job; changing the input under the same ID is a conflict.

A job ID alone is not acceptance. Confirm acceptance only after the vault durably owns every required original and can continue without the client. A caller may then release those inputs after verifying coverage. Git cleanup and its independent safety checks belong to the caller. Report lexical readiness separately. Full success additionally requires semantic search readiness, not just generated embeddings.

Persist per-source progress. Resume interrupted jobs automatically from verified steps. Keep valid successes when other sources fail, report partial success explicitly and retry only failed sources. Separate generating embeddings from publishing them to the vector index. An interrupted external write with unknown effect follows [ADR 0004](0004-preserve-error-context-and-effect-status.md).

Long ingestion must leave search, manual writes, status queries and new submissions responsive. Verify these operations during ingestion, not just when idle.

Source: Daniel, design interview, 2026-12-23, round 8, accepted Q49–Q57: “Embedding erzeugen und das Embedding dann speichern sind auch zwei einzelne Schritte.” On availability: “Das ist eigentlich der Grund, warum wir das überhaupt machen.”
