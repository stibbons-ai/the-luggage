# Keep deployment settings out of project files

A repository's versioned `.luggage.toml` may hold portable project and repository identifiers, descriptive metadata, tags and ingestion patterns. It cannot select or create a vault, choose a server, set credentials or change permissions. A shared repository cannot assume that every user names a work vault the same way. Vault routing lives in settings the user controls locally; see [ADR 0024](0024-require-explicit-routing-for-automatic-ingestion.md).

Separate `client.toml` from `server.toml`. Declare vaults in server configuration. Each inherits global defaults and may override individual settings; vaults do not inherit from one another. Accept read-only, externally managed files. Validate at startup; V1 changes require a restart. Reference secrets by file or environment variable, not inline values.

Persist vault identity, embedding model identity and dimensions, storage backend type and schema version in the vault. On incompatible configuration, block the affected operation or vault with a clear diagnostic rather than silently changing persisted state. Removing a vault declaration disables access and never deletes its data.

Source: Daniel, design interview, 2026-12-23, Q143: “ob ich den Vault Site Level nenne oder Work, ist ja mir überlassen.” “Genau, die Vault-Auswahl nicht”. Q137–Q142 and Q144: “rest alles ja”.
