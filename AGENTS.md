# the-luggage

## Rust engineering

When scoping issues, implementing changes or reviewing Rust, apply these decisions. Treat violations as blockers.

- [Trait dependencies](docs/adr/0001-traits-between-crates.md) and [adapter composition](docs/adr/0002-compose-adapters-at-the-binary.md): check dependency direction and run the same contract tests against every implementation of a changed trait.
- [Ownership and execution](docs/adr/0003-use-explicit-construction-and-synchronous-ports.md): check validated values at deserialization, justify shared ownership and prove bounded progress and shutdown with a stalled peer for changed I/O.
- [Errors and diagnostics](docs/adr/0004-preserve-error-context-and-effect-status.md): test each distinct cause through mapping. Where causes share a public code, verify CLI and MCP agree, redact sensitive data and produce exactly one correct private attribution per failure. For writes, test a lost acknowledgement after commit.

- [Concurrent progress](docs/adr/0027-prioritize-concurrent-progress-over-latency-targets.md): prove overlapping ingestion and retrieval work, including recovery after real process termination. Prefer correctness and bounded memory over latency targets.

## Build and verification

- Use Edition 2024. Target Rust 1.100.1 as the initial minimum, subject to dependency compatibility.
- In every workspace, including spikes, add or change dependencies only with `cargo add`; remove them with `cargo remove`. Never hand-edit `Cargo.toml`.
- For each registry dependency added or changed, use the latest stable release as the full `major.minor.patch` minimum (`cargo add crate@X.Y.Z`, not an exact `=X.Y.Z` pin). Verify the resolved version in `Cargo.lock`. If Cargo cannot meet these rules, stop and request approval with the reason.
- Require GitHub Actions for macOS builds, formatting, Clippy with warnings denied, unit, contract and integration tests, dependency audit and the MCP schema budget.
- Check transitive licenses for MIT compatibility in CI. Require explicit review of exceptions and generate third-party notices.
- Evaluate German-to-English and English-to-German retrieval with a multilingual embedding model. V1 needs no translation, language detection or language-specific classifiers. Keep the CLI and documentation in English.
- For release, diagnostics and upgrade changes, follow [distribution and migration guarantees](docs/adr/0028-distribute-a-standalone-client-and-server-binary.md).

## Agent skills

### Issue tracker

GitHub Issues on `stibbons-ai/the-luggage`. See `docs/agents/issue-tracker.md`.

### Triage labels

Five default triage roles, plus `spec` for parent specs. See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: `GLOSSARY.md` + `docs/adr/` at the root. See `docs/agents/domain.md`.

ADRs on `main` are immutable once implementation has started, which is from the first product code on `main`. Change a decision only with a new ADR that supersedes or amends it. In an existing ADR, add only a status line and links to its superseding or amending ADRs.
