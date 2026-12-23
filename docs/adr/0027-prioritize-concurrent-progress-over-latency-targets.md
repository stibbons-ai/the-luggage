# Require concurrent progress, not fixed latency targets

V1 must keep search, manual writes, new ingestion submissions and status queries working during ingestion. Verify useful results and durable progress under overlapping operations, not just a successful health check. Use real process termination and recovery tests across the queue, local transactions and external vector writes. Stream input in bounded batches; measure server memory separately from model and index processes.

Use a versioned synthetic retrieval corpus with expected answers for exact terms, paraphrases, German queries over English content, conflicting and superseded assertions, and vault isolation. Record latency percentiles as diagnostics, not V1 release gates. Run hardware-dependent benchmarks and real-model evaluations separately on the Studio, not on every pull request.

Source: Daniel, design interview, 2026-12-23, Q173: “Zum Beispiel Suche während Mining oder Mining während etwas anderes gerade verarbeitet wird, dass das grundsätzlich funktioniert. Das ist gut genug.” Q174, Q175, Q177 and Q180: “Sonst alles ja.”
