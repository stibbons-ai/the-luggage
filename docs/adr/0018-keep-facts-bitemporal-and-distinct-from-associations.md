# Keep facts bitemporal and distinct from associations

Track both when a fact applies and when it was considered recorded knowledge. Preserve both timelines through corrections, supersession and invalidation so callers can distinguish what applied at a date from what was known then. Keep conflicting assertions visible until explicitly resolved. Always record provenance; allow zero or more supporting memories.

Use stable identities, types, canonical names and optional aliases for entities. Suggest possible matches but require explicit merges. Provide standard predicates and allow users to add, rename and merge predicates. Co-occurrence supports discovery, never automatic assertion of facts.

Keep entity, fact and association operations behind application-owned traits. Implement them in a separate SQLite adapter for V1, using the vault's existing database. No graph database service or SQLite types in the contracts.

Source: Daniel, design interview, 2026-12-23, accepted Q96–Q102 and their rationale with “rest ja”; Q103: “ja, SQLite für V1. auch hier: trait + impl trennen.”
