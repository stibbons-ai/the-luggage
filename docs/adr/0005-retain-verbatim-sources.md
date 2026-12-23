# Retain verbatim sources independently of search indexes

Keep the full original content of each accepted source so extraction, chunking and embedding can be repeated after the original file disappears. A memory is independent of chunk boundaries. Explicit forgetting must address retained originals as well as derived memories, embeddings and indexes: rebuilding from retained content must not resurrect forgotten information. Hiding a result is insufficient.

Keep encryption at rest for verbatim content a storage implementation concern, invisible to callers. V1 adds neither encryption nor a configuration switch for it. This decision does not imply that derived data or backups are encrypted.

Source: Daniel, design interview, 2026-12-23, round 5, accepted Q28, Q29 and Q34 and their rationale: “Also erstmal ja”, “Die Trades bleiben davon agnostisch.” and “Sonst alles ja.”
