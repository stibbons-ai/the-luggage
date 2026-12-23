# Compose adapters at the binary

Only the binary selects concrete service implementations. Public interfaces accept service dependencies through traits, but exchange concrete shared domain values. Keep third-party client types and async runtimes out of those contracts so a backend change does not require consumers to adopt a different library or executor. Ordinary utility libraries need no wrapper.

Give each interchangeable adapter its own crate and verify implementations against the same behavioral contract tests. Start with external Qdrant for vector storage; embedded storage is not a V1 requirement.

Source: Daniel, design interview, 2026-12-23, round 2, accepted Q8–Q14 including their rationale: “Sonst alle deine Fragen. Ja.” On runtime scope: “Aber grundsätzlich die Schnittstellen sollten eher synchron oder am besten agnostisch von synchron oder nicht.”
