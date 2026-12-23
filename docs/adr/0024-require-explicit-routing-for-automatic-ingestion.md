# Require an explicit vault destination for automatic ingestion

Resolve the destination before transferring content, in order: explicit `--vault` for a manual invocation, the user-set repository-local Git setting `luggage.vault` (shared by linked worktrees), the most specific matching `client.toml` path rule, then the profile default for interactive use only. A route selects a destination and never grants access. Automatic ingestion needs an explicit route: do not infer it from a profile default, subscription, or versioned project or repository ID. Stop on ambiguity or denial, skip the source and never try a lower-priority destination.

Give scheduled ingestion its own credential, independent of the originating session profile, with an ingestion-only grant available. Recording the original profile as provenance does not grant it access. Explicit ingestion into multiple vaults creates independent copies with separate identities, histories, permissions and deletion. Never deduplicate across vaults. Route changes affect future ingestion only; moving existing data requires a separate explicit operation.

Respect Git ignore rules by default. Allow `!` to re-include ordinary exclusions, including server defaults, but never mandatory `deny` rules. Enforce exclusions before transferring content. Support a non-mutating dry run for every ingestion path. Report the destination and counts for discovered, excluded, unchanged, new and modified sources. Explain route and exclusion decisions on request without disclosing protected content.

Provide explicit incremental CLI discovery for Claude Code and omp sessions, including multiple profiles. Leave scheduling to the host. Do not interpret unknown JSONL as a supported session format.

Source: Daniel, design interview, 2026-12-23, Q147: “wenn etwas vom Server ausgeschlossen ist darf es mit einem Rufzeichenpräfix explizit wieder eingebunden werden”; Q145–Q146 and Q148–Q151: “Sonst alles ja”; round 21, Q152–Q157: “alles ja”.
