# Delay new crate releases by seven days

Status: Amended by [ADR 0034](0034-adopt-durare-after-vault-acceptance.md).

For every workspace, including spikes, add or change direct crates.io dependencies with `cargo add crate@X.Y.Z`. Use the highest stable, non-yanked version published at least seven days ago as the full minimum, not an exact pin. Check the lockfile. If that release requires a newer Rust compiler, raise the conflict rather than silently choosing an older crate. Unchanged declarations need not be rewritten.

Daniel chose a starting window of seven days on 2026-12-26 (“starten wir trotzdem mal mi t7”) to reduce exposure to malicious releases. The delay gives maintainers time to detect and yank a bad release, not proof that the code is safe. It also delays fixes. An urgent security exception requires Daniel's explicit approval and a reviewed, version-specific policy change; never disable the check globally.

[Cargo's resolver](https://doc.rust-lang.org/cargo/reference/resolver.html#publish-age) applies the delay to new resolutions but accepts already locked versions. CI therefore checks all tracked crates.io lock entries, including transitive ones, before compiling. It also compares changed declarations with the registry on PRs and main pushes. CI can check the result, not which editor or command produced it. Missing registry evidence blocks the check.

For rollout only, Daniel approved grandfathering eight versions already locked on `main` at `27e5aa6`: `libc 0.2.192`, `qdrant-client 1.21.0`, `rmcp 3.17.0`, `rustix 1.1.7`, `thiserror` and `thiserror-impl 2.0.24`, `tokio 1.55.0` and `uuid 1.30.0`. Each ages out individually, the last by 2026-12-30 12:19 UTC. This does not make them eligible as new minimums.

[Renovate](https://github.com/apps/renovate) needs repository access to propose eligible Cargo updates weekly. Its PRs run on GitHub-hosted runners, not trusted self-hosted machines. No automatic merges.
