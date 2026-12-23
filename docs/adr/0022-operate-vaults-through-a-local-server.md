# Operate vaults through a local server

Use authenticated Streamable HTTP and support stdio. Bind HTTP to loopback by default and terminate HTTPS at a reverse proxy for network access. Issue independently revocable tokens per client registration and authorize vault operations on the server. Validate typed TOML configuration and keep credentials outside it.

Start even if Ollama or Qdrant is unavailable. Keep lexical search, memory storage, ingestion acceptance and job management available. Report degraded operation and resume pending embedding work when dependencies recover. Do not report semantic readiness early.

Support consistent online backup and restore of each vault's authoritative state. The derived Qdrant index may be rebuilt rather than included in the backup.

Source: Daniel, design interview, 2026-12-23, confirmed Q116, clarified Q125–Q126 (“ich meinte die remote CLI, ja”), accepted Q132–Q136 and their recommendations (“Konfigurationen? Ja, grundsätzlich ja.” and “Sonst alles ja.”).
