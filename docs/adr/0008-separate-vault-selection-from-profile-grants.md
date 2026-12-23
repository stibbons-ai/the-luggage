# Select the active vault independently of profile grants

A profile can have a default vault. Only settings the user controls locally may route a project to another vault; a file versioned in the repository cannot. Routing never grants access. Changing the subscription used for a work project must not silently redirect work memories into a personal vault. See [ADR 0023](0023-separate-deployment-settings-from-project-metadata.md) and [ADR 0024](0024-require-explicit-routing-for-automatic-ingestion.md).

Search only the active vault by default. Searching multiple vaults requires an explicit request and authorization for each. Identify the originating vault on every result.

Source: Daniel, design interview, 2026-12-23, round 7, accepted Q44–Q46 and their rationale: “alles ja”. On routing authority, Q143: “Genau, die Vault-Auswahl nicht”.
