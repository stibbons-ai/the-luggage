# Separate input location from source identity

Status: Amended by [ADR 0039](0039-ingest-approved-server-paths.md).

Model ingestion input as a Rust enum: either a server-local path or supplied content. Keep source identity and provenance separate from that choice. A path describing uploaded content is metadata, never an instruction to open a server file. A Git source still needs its repository-relative path; a manual note need not invent one.

V1 includes a local uploader for remote ingestion, not a general remote CLI requirement. It selects and filters files locally and transfers content without putting the corpus through the agent's context. The server remains the sole vault writer, including for local CLI use.

Source: Daniel, design interview, 2026-12-23, Q129: “man kann entweder einen Dateipfad angeben, der muss dann Serverlokal sein, oder man übergibt den Inhalt.” Q130–Q131: “Sonst alles ja.” See [ADR 0016](0016-let-source-adapters-define-identity.md) and [ADR 0020](0020-keep-agent-interfaces-small.md).
