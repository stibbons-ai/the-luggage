# Distribute one binary without taking over dependency management

Distribute `luggage` through `cargo install the-luggage` and prebuilt Apple Silicon binaries on GitHub Releases. V1 targets Apple Silicon macOS. Provide a documented launchd example, not automatic installation. Operators manage Ollama and Qdrant; `luggage` checks compatibility and connectivity without controlling their lifecycle.

Provide a read-only `luggage doctor` for configuration, permissions, vault and SQLite health, Qdrant collections, Ollama model identity, stalled or failed ingestion and available disk space. Report problems without repairing or reinitializing data.

Apply only safe, additive schema migrations automatically at startup. Destructive or incompatible changes require explicit approval and evidence of a prior backup. Never silently recreate a vault. Use SemVer starting at 0.x, reaching 1.0.0 only after V1 guarantees are met. Explicitly version storage, CLI JSON and MCP contracts.

Source: Daniel, design interview, 2026-12-23, round 25, accepted Q181–Q186 and their rationale: “alles ja”.
