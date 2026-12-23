# Isolate vaults and authorize profiles independently

A server may host multiple vaults. Give each vault separate persistent stores, including separate vector collections, for independent backup, deletion and eventual encryption. This is not a substitute for authorization. Projects, tags and collections never confer access.

In V1, authenticate clients with separate credentials and enforce explicit read or read-write grants per profile and vault on the server. Deny access by default. A personal profile may be granted access to both personal and work vaults while the work profile can access only work. This allows a change of subscription without granting the work profile access to personal memories. Permission to access a vault is distinct from selecting it for an operation.

Future encryption at rest is a per-vault storage concern, not a change to the domain traits. Its design must account for metadata, vectors and backups as well as original content. No encryption feature in V1.

Source: Daniel, design interview, 2026-12-23, round 6, accepted Q35–Q37 and Q41 and their rationale: “Also mein Personal Profile hat Zugriff auf mehrere Vaults, Work hat nur auf einen.”
