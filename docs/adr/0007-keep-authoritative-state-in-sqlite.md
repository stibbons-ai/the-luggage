# Keep authoritative state in SQLite and rebuild vector search from it

Use one SQLite database in WAL mode per vault for V1, including source content, memories, facts, relationships and ingestion jobs. Use FTS5 for lexical search. Keep SQLite details inside the adapter. Prefer short transactional updates and concurrent status reads over optimizing analytical scans with DuckDB.

External Qdrant is a derived index only. Losing it may interrupt semantic search but must never lose knowledge. Rebuilding must be possible from the authoritative store without access to the original files.

Source: Daniel, design interview, 2026-12-23, round 7, accepted Q42–Q43 and their rationale: “alles ja”. See [SQLite WAL](https://sqlite.org/wal.html) and [DuckDB workload guidance](https://duckdb.org/docs/current/guides/performance/how_to_tune_workloads.html).
