# Preserve error context and distinguish retryability from effect status

Each trait-specific error must convert into the shared `DomainError` via `From` or `Into`. Map dependency failures inside the adapter. Preserve the operation, relevant identifiers, decision fields and distinct safe causes through each conversion without exposing dependency types. CLI and MCP return the same stable, machine-readable codes and decision fields so callers never need to parse messages.

For writes, report retryability (`Retryable`, `Permanent`) separately from effect status (`NotApplied`, `Applied`, `Unknown`). A timeout after commit can be transient. Never repeat an applied write. For an unknown effect, reconcile first or use a guaranteed idempotent replay. Retryability alone does not authorize replay.

Enrich errors as they propagate. The responsible handler logs each failure once using local structured `tracing` events, correlation IDs and safe cause fields. Keep secrets, document contents and raw provider messages out of diagnostics and public responses. Keep event production independent of the subscriber so a future OTLP exporter need not change callers. V1 has no OTLP dependency, configuration or export.

Source: Daniel, design interview, 2026-12-23, round 4, accepted Q21–Q26 and their rationale: “Q25: ja. ggf. späteres OTLP aber schon \"mitdenken\". kein V1 feature” and “rest: ja”.
