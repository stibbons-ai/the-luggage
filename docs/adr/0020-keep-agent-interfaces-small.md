# Keep agent interfaces small and separate from administration

Prioritize observed agent workflows over feature parity when exposing MCP tools. Keep schemas compact: tool definitions consume context even when unused. Expose eight MCP tools in V1: `luggage_search`, `luggage_get`, `luggage_remember`, `luggage_ingest`, `luggage_job`, `luggage_graph`, `luggage_fact` and `luggage_recall`. Search covers filtered listing; remember covers diary entries and batch writes. Measure the complete serialized tool definitions, including descriptions and schemas, with the configured tokenizer. Set a reviewed token budget from the first complete definitions and enforce it in tests.

Agent-to-agent coordination (events, task handoff, artifacts) is out of scope. Luggage offers no such tools.

Support authenticated Streamable HTTP. Expose every MCP operation through the local CLI. A remote CLI is desirable but not a V1 release requirement. Keep administration such as credentials, backups and migrations off MCP. Provide readable CLI output and stable JSON for automation.

Support batch reads and writes for memories and facts with individual outcomes. Represent host, harness, profile, project and session as structured context, not proof of authority. Separate permanent deletion from read and write grants. Permanent deletion is CLI-only in V1, even for profiles with delete permission.

Use a configurable local tokenizer. Default search to 4,096 tokens and ten hits; default recall to 2,048 tokens and ten hits. Count formatting and metadata against the budget. The configured tokenizer defines the count, not the caller's possibly different model.

Ship a harness-neutral skill and generate integration instructions on request. Do not edit harness instruction files without explicit permission.

Source: Daniel, design interview, 2026-12-23, round 16, Q115: “wir wollen bewusst die Toolanzahl klein halten, weil MCP Tools ja auch wieder die Context-Window füllen.” Q114, Q117–Q124, Q127 and Q128: “sonst alles ja” and “rest alles ja”. Q125–Q126: “ich meinte die remote CLI, ja”. On coordination, design review: “haben wir explizit ausgeschlossen. für agent-messaging etc. verwende ich herdr”.
