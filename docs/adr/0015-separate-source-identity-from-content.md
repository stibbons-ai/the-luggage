# Separate source identity from content

Status: Amended by [ADR 0035](0035-confirm-semantic-indexing-before-success.md).

Amended by [ADR 0038](0038-ingest-append-only-sessions.md) for session revisions and embedding reuse.

Identify a source within its vault independently of its current contents. Use SHA-256 of the original bytes to compare content, never timestamps or semantic similarity alone. Retain immutable revision history and search active content by default. A missing original is not a request to forget it.

For append-only sources, verify the existing prefix before processing an extension. Preserve prior content without repeatedly storing the entire growing prefix. Snapshot sources replace the active revision; immutable sources do not change. These rules describe how content changes, not document-specific editorial conventions.

Within a source, reuse existing indexed embeddings for unchanged chunks when the full embedding input and configuration match. Similarity is not equality: even a single negation can reverse the meaning. Cross-source storage and embedding reuse are not V1 requirements.

Source: Daniel, design interview, 2026-12-23, round 11, accepted Q74–Q76 and Q78–Q80: “Sonst alles ja.” On Q77: “Ja, aber kein Versions 1 Feature.” Git identity: [ADR 0016](0016-let-source-adapters-define-identity.md).
