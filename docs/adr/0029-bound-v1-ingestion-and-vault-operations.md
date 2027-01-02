# Keep V1 ingestion and destructive operations within explicit boundaries

Status: Amended by [ADR 0039](0039-ingest-approved-server-paths.md).

Ollama or Qdrant outages do not block acceptance if all required originals are durably stored. Never acknowledge acceptance if the vault is unavailable, storage cannot commit or the source set is incomplete. Agent-triggered file and session ingestion counts as automatic: require trusted routing or an explicitly authorized destination, not a profile default. Remote MCP cannot read server files by default. Allow server-local ingestion only under explicitly approved roots.

Collections can span projects, never vaults. Deletion granularity follows [ADR 0025](0025-limit-forgetting-to-managed-data.md).

Deliver V1 in usable increments: Rust foundations and spikes, durable ingestion, hybrid retrieval, authenticated interfaces, session and project ingestion, graph and recall, then backup and administration. The first increment after the spikes must by itself replace unreliable mining: durable ingestion with acceptance and job status, hybrid search that works during ingestion, and `luggage_search`, `luggage_ingest` and `luggage_job` over authenticated MCP, for sessions and Markdown only. Everything else in V1 follows it. Prove the V1 guarantees before 1.0. Extend via compiled crates and Cargo features, not a runtime plugin system.

Source for the first increment: Daniel, design review, 2026-12-23: “sonst stimme ich zu”.

Source: Daniel, design interview, 2026-12-23, round 26, accepted Q187–Q193: “bisher alles ja” and “Sonst alles ja”.
