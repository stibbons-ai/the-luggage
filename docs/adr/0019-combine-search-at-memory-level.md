# Combine search results at memory level and bound returned context

Default to hybrid search with separately selectable lexical and semantic modes. Fuse SQLite FTS5 and Qdrant rankings using reciprocal rank fusion behind a `Ranker` trait rather than comparing raw scores. No ML reranker or default recency boost in V1. If embedding or vector search is unavailable, return explicitly degraded lexical results for hybrid requests; fail an explicitly semantic request.

Apply authorization and requested filters before limiting candidates: vault, project, memory kind, tags, source, source type, agent, harness, entity, collection, recording interval and revision scope. Graph expansion is opt-in and depth-limited. Return one hit per memory with verbatim excerpts, provenance and match methods. Offer detailed ranking diagnostics on request and full memory retrieval separately.

Search accepts both a result limit and a token budget. Apply a finite default when callers omit the budget. Recall is a separate, explicit, budgeted request for project context; the harness decides when to invoke it. Never shorten the stored original to fit a response.

Source: Daniel, design interview, 2026-12-23, round 15, accepted Q104–Q113 and their rationale: “Q111: ja, mit sinnvollem default Wert” and “rest alles ja”.
