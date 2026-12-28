# Validate source-revision workflows before selecting Durare

Status: Amended by [ADR 0034](0034-adopt-durare-after-vault-acceptance.md), accepting [ADR 0031](0031-use-durare-for-source-revision-workflows.md) with amendments.

Use one independently recoverable workflow per source revision, grouped by ingestion job, so dispatch order does not determine source identity. Verify completion against the expected revisions. Validate the cost of this granularity in a Luggage-specific spike. Durare is the preferred candidate, not an adopted dependency.

Select the embedding model at vault creation. Record its identity, dimensions and relevant configuration to prevent mixing incompatible vector spaces. Keep embedding generation and vector storage behind separate traits but within one recovery step. Only checkpoint the outcome, not the vectors. A retry can recompute them and safely repeat the same logical write.

Before adopting Durare, interrupt each step, restart across a binary upgrade and vary source order and count. Require no lost or duplicated memories, no persistent vector copies outside Qdrant, responsive search and status during ingestion, and no engine or runtime types in application contracts. If meeting these guarantees requires a second scheduler, prefer a small purpose-built pipeline instead.

The same spike must prove the bridge between synchronous ports and the Tokio-based adapters V1 needs (HTTP server, Qdrant client, workflow engine): no blocked executor under overlapping search and ingestion, and bounded shutdown with a stalled peer. Work that only persists state behind application traits may start in parallel, following [ADR 0003](0003-use-explicit-construction-and-synchronous-ports.md). Work that executes ingestion steps waits for the spike.

Source for the bridge requirement: Daniel, design review, 2026-12-23: “sonst stimme ich zu”. On ordering: “I think 4 doesn't have to wait for the engine. it only ever sees traits and domain types anyway”.

Source: Daniel, design interview, 2026-12-23, confirmed Q67–Q69 and Q71 with their recommendations: “ja, alles ja”. See the [Hex replay experiment](https://github.com/stibbons-ai/hex/blob/886782921ca23cfaf26742718a9b5a0bbf84cb0c/spikes/81-intake-recovery/FINDINGS.md).
