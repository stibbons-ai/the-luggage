# Separate verbatim extraction from embedding preparation

Apply safe default and explicit exclusions before taking custody of content. Excluded material must not enter retained originals or derived data. Exclusions do not guarantee detection of every secret. Not indexing a tool result is not the same as excluding it from storage.

Source adapters supply content and provenance. Format-specific `MemoryExtractor` implementations extract memories deterministically without an LLM: Markdown sections, plain-text paragraph groups, complete manual submissions and structured session contributions. Include every eligible user and assistant message without judging its future relevance. Retain eligible tool calls and results in the session original but do not index them as standalone memories by default.

Use Tree-sitter for structural extraction in V1 for Rust, TypeScript, JavaScript, TOML, YAML, JSON, CSS and HTML. Python is explicitly out of scope.

Keep a memory intact for recall. Split embedding input at natural boundaries when needed to fit the model's token budget, accounting for context such as project, source and heading. Never silently truncate. Keep that context out of the verbatim memory and include it when checking whether an embedding can be reused.

For V1 ingestion, match the built-in MemPalace 3.12.0 miners: detect [entity mentions](https://github.com/MemPalace/mempalace/blob/v3.12.0/mempalace/miner.py), derive [co-occurrence links](https://github.com/MemPalace/mempalace/blob/v3.12.0/mempalace/hallways.py) and support optional [heuristic classification](https://github.com/MemPalace/mempalace/blob/v3.12.0/mempalace/general_extractor.py). A co-occurrence is not a fact. Keep explicit fact entry; do not generate summaries, classify via an LLM or infer facts automatically during ingestion.

Source for enrichment scope: Daniel, Q94: “wenn mempalace das macht, dann machen wir das in V1 auch. sonst nicht in V1”.

Source: Daniel, design interview, 2026-12-23, round 13, confirmed Q87–Q93 and Q95: “Rust, Typescript, JavaScript. Python definitiv NIHCT in V1” and “sonst alles ja”. Q91 addition: “die \"zugehörigen\" Sprachen wie toml, yaml, json, css, html sollten auch bereits in V1 unterstützt werden.”
