# Keep MemPalace migration out of the V1 product

A separate, post-V1 `luggage-import-mempalace` workspace crate provides a local CLI using the same application traits. Only the importer understands MemPalace, Chroma and wing mappings. Keep these dependencies and mapping configuration out of the regular binary, server and vaults. Require an explicit destination vault and project for each imported wing. Report unmapped wings without falling back to a default.

Prefer re-ingestion from available originals to use native extraction and chunking. Preserve otherwise unrecoverable drawers, manual entries and diaries as legacy sources with their available provenance. Do not invent missing originals. Import entities, facts and historical validity where available; recompute derived associations.

Parallel operation, comparative evaluation and production cutover belong to the operator's deployment, not this project.

Source: Daniel, design interview, 2026-12-23, round 23, accepted Q166–Q171 and their rationale, restricting Q170 to the importer. On Q172: “72 betrifft nicht dieses Projekt, aber ja.”
