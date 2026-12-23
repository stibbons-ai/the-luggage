# Write from scratch instead of forking mempalace-rs

The Luggage exists because ingestion into MemPalace often failed or timed out without telling the caller whether anything was stored. We considered forking [jxoesneon/mempalace-rs 0.5.1](https://github.com/jxoesneon/mempalace-rs/tree/11ed4e4ea0aa216f50763f9302b2fa4facfaf8e5) (MIT) and chose a separate project instead, because its weaknesses sit in exactly the path we need to be reliable:

- [Conversation mining](https://github.com/jxoesneon/mempalace-rs/blob/11ed4e4ea0aa216f50763f9302b2fa4facfaf8e5/src/convo_miner.rs#L297-L374) records a modification time per chunk, and [the retry check](https://github.com/jxoesneon/mempalace-rs/blob/11ed4e4ea0aa216f50763f9302b2fa4facfaf8e5/src/vector_storage.rs#L229-L235) reads the last row for a path rather than a completed revision. A crash after the first of ten chunks can make the retry skip the other nine.
- [Batches commit SQL before the index is updated](https://github.com/jxoesneon/mempalace-rs/blob/11ed4e4ea0aa216f50763f9302b2fa4facfaf8e5/src/vector_storage.rs#L800-L847), and [startup repair](https://github.com/jxoesneon/mempalace-rs/blob/11ed4e4ea0aa216f50763f9302b2fa4facfaf8e5/src/vector_storage.rs#L174-L183) only notices an empty index.
- It serves [MCP over stdio only](https://github.com/jxoesneon/mempalace-rs/blob/11ed4e4ea0aa216f50763f9302b2fa4facfaf8e5/src/mcp_server.rs#L152-L165): no authenticated HTTP, no ingestion tools, no job status.

A fork would have to replace completion tracking, add the server and still need an importer, since its storage cannot read the existing data. The parts worth reusing (chunking, embedding, search) lie outside the critical path and may be borrowed with their notices.

These are failure scenarios read from the source at that commit, not reproduced incidents.

Source: Daniel, 2026-12-23: “der rewrite wird ein eigenständiges Projekt”; confirmed recording this rationale: “ja, mach so”.
