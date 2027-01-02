# Run the Luggage server

Create a private token file and the configuration directory:

```sh
umask 077
mkdir -p "$HOME/.config/luggage"
openssl rand -hex 32 > "$HOME/.config/luggage/token"
```

Save `$HOME/.config/luggage/server.toml`, replacing `/Users/me` with your absolute home directory:

```toml
listen = "127.0.0.1:7414" # default
ollama_url = "http://127.0.0.1:11434" # default
qdrant_url = "http://127.0.0.1:6333" # default
token_file = "/Users/me/.config/luggage/token"

[vaults.personal]
path = "/Users/me/.config/luggage/vault.sqlite"
```

The vault directory must already exist. A mistyped path to an absent file can create a new, empty vault (`vault_created`); the server refuses foreign files and incompatible vaults. Do not move or delete vault files while the server is running: it can keep accepting submissions into the removed file. If the vault file is missing but its `-wal`, `-shm` or `-journal` file is still there, the server refuses to start with `orphaned_vault_sidecars` and leaves those files alone: restore the vault file next to them, because they can hold accepted originals.

The current vault schema is 7. Startup reports `unsupported_vault_schema` for vaults with an older or newer schema version. For a newer vault, run the version that made it instead of setting it aside. For an older vault, stop the server, move the vault file and any matching `-wal`, `-shm` or `-journal` files together to another directory, then restart to create a new vault. Copy the saved files together and keep their original names when moving or copying them. If you rename just the vault file, SQLite ignores the `-wal` and recovery can silently miss accepted originals.

To recover originals from a version 1–6 vault, open the copy with SQLite. Use `job_revisions` to find each job's revisions. In versions 3–6, join `revisions.id` to `originals.revision_id` for the bytes in `originals.original`; in versions 1 and 2, read `revisions.original`. Match `revisions.source_id` to `sources.id` for `sources.key`. Export each original with `writefile()` in the `sqlite3` shell or with a SQLite library; printing it in the shell adds a newline and can escape control characters. Never open a database and WAL from untrusted sources (see [ADR 0034](adr/0034-adopt-durare-after-vault-acceptance.md)).

In version 7, read `originals.head` for the selected revision. For Markdown, append only its own `originals.original` BLOB. For a session, append the `originals.original` BLOBs of the same `revisions.source_id` with `revisions.id` up to and including the selected revision, in ascending revision ID order. Use only the selected revision's head: older heads are not part of the body. `originals.start` is the body's byte count before that part (excluding the head); an empty part still has a row. Write the bytes without separators and verify their SHA-256 against `lower(hex(revisions.hash))` of the selected revision. For replay, use `sources.type`: send sessions with `type: session` and no key.

Keep normal clients disconnected from the new server until the old jobs are recreated and checked. Recreate them in ascending `jobs.sequence` order for versions 2–7, or `jobs.rowid` for version 1. Reuse each job's original `jobs.request_id`; receipts get new job IDs and acceptance times. Recovered memories therefore get new recording times too: the recording filters see the recovery, not the original dates. If a historical job exceeds today's 16-source limit, divide it into consecutive batches. Use its original request ID for the first batch and stable new IDs that do not collide with any saved request ID for the others. Never put two revisions of the same source in the same request. After ingesting, compare each receipt's `sha256` to `lower(hex(revisions.hash))`. [Run the semantic indexing peers](#run-the-semantic-indexing-peers) and wait until neither `lexical` nor `semantic` is `pending`, then check each receipt for failed sources. Replaying jobs out of order can make an older Markdown revision active or prevent accepting a session prefix. Do not sort by `revisions.id` (returning content reuses its revision) or `accepted_at_unix_ms` (times can tie or go backwards).

Configure exactly one vault and one ordinary token reference (`token_file` or `token_env`, which names an environment variable). No inline tokens. Restart after config changes. For network access, terminate HTTPS at a reverse proxy and set `allowed_hosts` before `[vaults.*]` in `server.toml` to the hostnames the proxy forwards. `localhost`, `127.0.0.1` and `::1` remain allowed for the local CLI; any other loopback address, such as `127.0.0.2`, needs its own entry. Requests with an `Origin` header are refused.

Save `$HOME/.config/luggage/client.toml`:

```toml
url = "http://127.0.0.1:7414/mcp" # default
token_file = "/Users/me/.config/luggage/token"
```

The CLI only connects to plain HTTP on loopback. `serve`, `ingest`, `job` and `search` accept `--config P` to select a different file.

## Run the semantic indexing peers

Install [Ollama](https://ollama.com/download) and run it on loopback (for a CLI-only install, `OLLAMA_HOST=127.0.0.1:11434 ollama serve`). Pull `ollama pull qwen3-embedding:4b` against that instance. Check `/api/tags` on the configured Ollama URL: the tag must report digest `df5bd2e3c74cd8d069d21dc038f1b359fcdc9458fce1c99bd43c9eb1518ff907`, with or without `sha256:`. The tag is mutable; do not replace the pinned model with another digest. If the registry's tag no longer matches, restore a copy of the pinned model. The vault cannot switch embedding models.

Install [Qdrant 1.21.0 for Apple Silicon](https://github.com/qdrant/qdrant/releases/download/v1.21.0/qdrant-aarch64-apple-darwin.tar.gz). Before extracting, verify SHA-256 `42fa18e85665494fa2df53581f7ef109a3a80b09ff3442e635ca7968cf1ee7b7` with `shasum -a 256`. Run its binary from a private working directory with persistent storage, for example:

```sh
QDRANT__SERVICE__HOST=127.0.0.1 QDRANT__SERVICE__HTTP_PORT=6333 \
  QDRANT__STORAGE__STORAGE_PATH="$PWD/storage" /absolute/path/to/qdrant --disable-telemetry
```

The server manages its own cosine collection in Qdrant, named `luggage-<vault UUID>`. It holds source keys, revision hashes, positions and vectors, but no text; keep Qdrant's storage as private as the vault. Setting a vault aside or deleting it leaves its collection in Qdrant. Do not point Luggage at an incompatible collection or delete its points. The Luggage CLI and both semantic peer settings require plain HTTP on loopback. Set peer URLs to the origin only, without a path or query. The server does not start, stop or upgrade either peer.

## Run and use Luggage

Start with `luggage serve`. It logs JSON events to stderr; keep reading them, because events are dropped while stderr is full. Wait for `server_ready` or a successful request: a TCP connection can succeed while startup recovery is still running. Connect an MCP client to `/mcp` using `Authorization: Bearer <token>` and call `luggage_ingest` with a caller-generated request ID and the original text for every source. For example:

```sh
printf 'Authorization: Bearer %s\n' "$(cat "$HOME/.config/luggage/token")" |
  curl -sS -H @- -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' \
    --data '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"luggage_ingest","arguments":{"request_id":"note-001","sources":[{"key":"example/note","content":"Hello\n"}]}}}' \
    http://127.0.0.1:7414/mcp
```

A receipt in `result.structuredContent` confirms custody of the listed originals, not search readiness. Keep the request ID across retries: identical keys and content return the same job and its current readiness; different input returns `request_conflict`. Submit at most 16 sources per job. Larger lists return `invalid_request` with cause `too_many_sources`, permanent and not applied. The separate 32 MiB request body limit returns `payload_too_large`.

For Markdown, supply a `key` and `content`; `type: markdown` is optional. For Claude Code and omp, send the complete newline-terminated JSONL file as `{"type":"session","content":"…"}` with no `key`. The server returns its key (`omp:<id>`, `claude-code:<sessionId>` or `claude-code:<sessionId>:<agentId>`). Submit the complete file again under a new request ID when the session grows. The encoded request must fit the 32 MiB limit, so JSON escaping reduces the usable file size. If the encoded request exceeds that limit even when sent alone, use [server-local ingestion](#ingest-server-local-files) to update the session until the raw file itself exceeds 32 MiB. The server verifies the saved prefix, excluding omp's mutable title line, and retains and indexes only the new body bytes. The receipt gives the byte count and SHA-256 of the entire submitted original.

Search indexes text from user and assistant messages and from human prompts queued while Claude Code works (stored as attachments). It skips thinking, tools and their results, images, other roles, and messages marked as metadata, summaries, synthetic, or task notifications. Unmarked harness text, such as local command output and interruption notes, can still be indexed. See [ADR 0038](adr/0038-ingest-append-only-sessions.md) for the exact rules.

A missing Markdown key or any session key returns `invalid_request` / `invalid_source_key`. Read a session with an incomplete last record (`incomplete_session_record`) again before submitting. Without a final newline, the server reports this cause only if the whole text or its complete prefix is a recognized session with at least one complete message. Other unrecognized text, including a session cut before its first complete message, returns `unsupported_session_format`. Malformed records and conflicting IDs can also cause that refusal. A `source_conflict` means the body differs from its stored prefix (`session_prefix_mismatch`), is a shorter prefix not previously accepted (`session_shorter_than_stored`), or the key already belongs to another source type (`source_type_mismatch`). These refusals do not accept any source in the request. `error.source_index` and the matching failure event identify the source's zero-based position in the submitted list.

An HTTP/1.x refusal that leaves an unread request body closes the connection. Open a new connection if the response carries `Connection: close`. If you keep uploading more than 64 MiB or for more than 2 seconds after the refusal, you may see a connection error instead of the status. Check the bearer token and request size before retrying; replaying the same input with the same request ID is safe.

Read the job with `luggage job JOB_ID` or `luggage job JOB_ID --json`. JSON mode writes one versioned object to stdout; exit codes are 0 for success, 1 for operation failure, and 2 for usage. MCP `luggage_job` returns the same receipt or tool error.

Each source has separate `lexical` and `semantic` readiness: `pending`, `ready` or `failed`. Each job-level readiness is pending while any source has that stage pending, then failed if any source failed that stage, or ready when all are ready. The job's `state` is `accepted` while any source is pending. It is then `succeeded` if all sources are ready in both stages, `failed` if all sources have a failed stage, or `partially_succeeded` if successes and failures are mixed. A successful lookup exits 0 for any job state. Look for `extract` and `fail_revision` events to distinguish extraction errors from errors recording failure.

`failed` and `partially_succeeded` are final until a retry. Use `luggage job JOB_ID --retry-failed` or pass `"retry_failed": true` to `luggage_job`. The server resets only revisions with a failed stage and returns the receipt after the reset. Failed extraction restarts both stages; failed indexing keeps lexical results searchable. Successful and already pending revisions are untouched. Other jobs sharing the same revision see its reset too. Without the flag, job lookup never writes. Repeating the retry while the revisions are pending or ready does nothing; if they have failed again, it starts a new attempt. Repeating ingestion, even under a new request ID with the same content, does not reset a failure.

A session source is only ready if all parts through the submitted revision are ready. A stage is pending if any required part is pending, then failed if any failed. Until lexical readiness is ready, semantic readiness reports the same state. Retrying a job also restarts failed earlier parts of its sessions, never parts added after the job's revisions.

When Ollama or Qdrant is unavailable, the server still starts, accepts originals, extracts and serves lexical search and job status. Semantic readiness stays pending and resumes without a restart once the peer returns. An input that cannot be split locally fails immediately; eight consecutive refusals of the same batch by a responding model also fail the revision. For indexing problems, check the `operation_failed` log event for `embedding_failed` or `vector_store_failed` and its `cause` (for example `embedding_digest_mismatch` or `vector_collection_mismatch`). An `embedding_timeout` while `semantic` stays `pending` means Ollama did not answer within the deadline, including queueing; embedding calls may take up to 2,048 counted tokens and have 90 seconds. Repeats of the same diagnostic within a semantic workflow step are suppressed; reads and writes with different effects are logged separately, and the final refusal is logged as `permanent`. `permanent` alone does not mean indexing has stopped: a storage error such as `storage_corrupt` is logged that way too, but the revision stays `pending` and is retried. Only `semantic: failed` stops indexing; start it again with `--retry-failed`. Events tied to a revision include its fingerprint, not its content. A vault opened with an incompatible model pin fails with `embedding_model_mismatch`; keep the files and use the matching binary. When the semantic part of a search fails, the server also logs `operation_failed`, with operation `search` and code `semantic_search_unavailable`; that alone does not mean indexing failed.

The server attempts to recreate the Qdrant collection if it is still missing on a second check. It checks for recorded collection loss before writing each batch and again before marking a revision ready. If a check finds a new recorded loss, indexing restarts at the first batch. If the vault already has ready revisions with memories, the server logs `vector_collection_missing` for recorded loss, and losses in quick succession can share one event; those ready revisions are not indexed again. The same cause with operation `search` means only that the collection was absent during that search, for example because nothing has been indexed yet; it is not a recorded loss. The checks do not detect individual point loss or collection loss after the final check. Copies of the vault share the same collection. If another server recreates a missing collection, this server may not record the loss, even if one of its own requests returned 404. Newly ready and already-ready revisions can then be missing points without a `vector_collection_missing` event from this server. Account for copies before deleting or rebuilding the collection. [Issue #58](https://github.com/stibbons-ai/the-luggage/issues/58) tracks a rebuild command.

Indexing a file with many Markdown sections can block new submissions. In one measurement, indexing 200,000 sections delayed a submission by 4.2 s; at 1.6 million sections a submission returned `deadline_exceeded` with effect `unknown` after 10 s. Replay the identical request with the same request ID afterwards. Use session ingestion for continuing Claude Code and omp transcripts so earlier text is not extracted or embedded again. If one extraction holds the vault's write lock long enough, Durare can exhaust its recovery claim retries, causing the server to exit as abandoned and the supervisor's restart to recover accepted work. [Issue #11](https://github.com/stibbons-ai/the-luggage/issues/11) tracks batched extraction.

## Ingest server-local files

Create a path token on the server machine:

```sh
umask 077
openssl rand -hex 32 > "$HOME/.config/luggage/server-path-token"
```

Add these settings to `server.toml` and restart:

```toml
[server_paths]
roots = ["/Users/me/notes", "/Users/me/session-exports"]
token_file = "/Users/me/.config/luggage/server-path-token"
```

Use `token_env` instead of `token_file` if the server gets the path token from the environment. Roots must be absolute and at least one must be listed. Keep credentials and vault files outside the approved roots. Missing or unmounted roots do not prevent startup; they approve no paths while unavailable.

Make a separate CLI client config, such as `$HOME/.config/luggage/local-client.toml`, using the same loopback URL and the path token file. Retain the ordinary token for network clients. The path token also grants ordinary MCP access; don't give it to a client unless it should be able to submit files on the server. `Host` and remote address don't affect that permission.

```sh
luggage ingest /Users/me/notes --dry-run --json --config "$HOME/.config/luggage/local-client.toml"
luggage ingest /Users/me/notes --config "$HOME/.config/luggage/local-client.toml"
luggage ingest /Users/me/notes/draft.md --no-wait --json --config "$HOME/.config/luggage/local-client.toml"
```

The path can be a file or directory. The CLI resolves a directory link named as the argument, then checks approval before selection. Named file links and links encountered during selection are excluded. Inside a checkout, `git` must be on `PATH`: Git applies its own rules, including `.gitignore`, `.git/info/exclude` (also for linked worktrees) and the configured excludes file. Tracked entries that match a rule are excluded too. For a named path inside a checkout, the innermost repository's rules apply. Naming a repository that an outer repository ignores still ingests it. Outside checkouts, the walk applies no ignore rules, but any checkouts it meets below the named path apply their own. Hidden entries are eligible and `.git` metadata is skipped.

The CLI sets `GIT_NO_LAZY_FETCH=1` to prevent Git from fetching missing objects. This requires Git 2.45.0 or later, or a maintenance release in the 2.39 through 2.44 series starting at 2.39.4, 2.40.2, 2.41.1, 2.42.2, 2.43.4 or 2.44.1, respectively. Older versions ignore the setting without warning, so a prepared repository could run its own command. Update Git before ingesting checkouts you did not create.

Selection stops before the first submission if Git cannot start (`git_unavailable`), Git fails or warns (`git_selection_failed`), or the filesystem walk fails (`walk_unreadable`). An unreadable or symlinked `.gitignore` is an example of a Git warning. Entries that vanish during the walk are skipped. Each Git call has 60 seconds for launch, output and exit together. On expiry, the CLI reports `git_deadline` and kills the Git process it started, not helpers started by a wrapper named `git` or by an older Git that ignores `GIT_NO_LAZY_FETCH`. A launch still pending when the CLI exits can survive.

In a sparse checkout, selection stops with `git_selection_failed` if a tracked `.gitignore` is marked skip-worktree and missing from a directory that exists on disk. This applies anywhere in the same checkout, even outside the named path. Git can read its rules from the real index, but the empty selection index hides them. Restore the file by including it in the sparse patterns, or use a full checkout.

Eligible originals are UTF-8 `.md`, `.markdown` and supported session `.jsonl` files, case-insensitively. The 32 MiB limit applies to the raw file, not the encoded request. The server verifies the resolved path is inside an approved root and opens it without following any symlink in the resolved path. A hard link counts as a file where it lies. Moving a real directory during a read is not detected. Markdown uses `file:<canonical absolute path>` as its source key; sessions keep their own identity. Ingesting a moved or renamed Markdown file by path creates a second source; the old source stays searchable.

`discovered` counts files, links and special entries met, plus one per ignored directory. An ignored directory's contents aren't counted. Inside a checkout Git does not list special entries like FIFOs or sockets, so they don't count unless named directly, in which case they count as one discovered and one excluded. `excluded` includes entries skipped by rules, links, counted special files, other extensions and JSONL the server doesn't recognize as a supported session. A session that conflicts with the stored original or a session with an incomplete last record is refused rather than excluded. The CLI still submits the other selected files. If submission stops early, the discovery count still covers the walk, including selected files not reached.

Dry runs don't modify the vault or start workflows. They report the vault, `discovered`, `excluded`, `new`, `modified`, `unchanged` and `refused`. If a dry run stops during file previews, it reports `error` and partial counts. Markdown is unchanged if it matches the newest accepted job for that key. A session is unchanged if it matches a retained revision. A dry run compares each file with the vault, not with other files in the run. Two versions of one new session both count as new, but a real run can refuse one of them.

A real run submits one job per selected source, even unchanged ones, and reports `jobs` (path and last receipt), `refused` (path and error), aggregate `state`, and `error` if interrupted by a failure. A failure before submission uses the usual error object. A failed ingestion call reports its request ID even if no receipt was returned. The CLI gives each file up to 30 seconds for submission and retries, then stops the run if retryable errors persist. `--json` writes one object with `schema_version: 1`; summaries also have `dry_run`.

| Exit | Meaning |
|---|---|
| `0` | Completed dry run without refusals; or at least one job accepted, all jobs reported `succeeded`, no refusals. |
| `1` | Refused input, a failed source, any failure that stops a dry or real run before observation, or nothing accepted in a real run. |
| `2` | Invalid usage, including `--no-wait` with `--dry-run`. |
| `3` | Work accepted but success unconfirmed; for example, `--no-wait` returned pending receipts or the server stopped during observation. A known failure still exits `1`. |

The aggregate state is `nothing_accepted` with no jobs, `accepted` while any job is pending, then `succeeded`, `partially_succeeded` or `failed`. A refusal counts as a failure. After an early stop, `state` reflects only jobs submitted and refusals already reported, so `succeeded` can appear beside `error` even though some files were never sent. The default wait may last hours if a peer is unavailable. With `--no-wait` or if submission stopped early, the CLI reports the receipts returned at submission without observing the jobs. Use `luggage job` to check later. Exiting the CLI doesn't cancel jobs.

The same `/mcp` tool accepts `{"request_id":"…","path":"/absolute/file.md","dry_run":true}` with the path token. Omit `dry_run` for a real submission. Do not mix `path` with `sources` or use `dry_run` with supplied content. A path call's request body must fit in 64 KiB or the server returns `path_body_too_large`; the raw file limit is still 32 MiB. A path preview returns `{"schema_version":1,"vault":"personal","change":"new"}` (or `"modified"` or `"unchanged"`); an approved directory returns `change: null` for preflight only. Ordinary tokens receive `unauthorized` / `server_path_not_allowed`. A `key` in supplied content is never a request to read a file. The `path` form is not in the published tool schema, so an MCP client that validates arguments against the schema will reject it.

## Search

Use `luggage search "hello world" --json` or call MCP `luggage_search` with `{"query":"hello world"}`. `hybrid` (default) combines exact-text and meaning matches. Use `--mode lexical` for exact-text only without contacting peers, or `--mode semantic` for meaning only; MCP takes `mode`. The query is limited to 4,096 UTF-8 bytes. In lexical matching, all words must match, ignoring case and diacritics (`C++` finds `C`). Punctuation separates words; words within a term must be adjacent and in order. More than 32 tokens in one term makes lexical and hybrid search return `search_term_too_long`: put spaces between the parts or use a shorter term. To search for a literal option, put `--` before the query, as in `luggage search -- --config --json`.

| MCP argument | CLI flag | Filter or bound |
|---|---|---|
| `source` | `--source` | Exact source key |
| `source_type` | `--source-type` | `markdown` or `session` |
| `recorded_from_unix_ms` | `--recorded-from` | Inclusive start, Unix milliseconds |
| `recorded_until_unix_ms` | `--recorded-until` | Exclusive end, Unix milliseconds |
| `limit` | `--limit` | 1–50 hits, default 10 |
| `max_tokens` | `--max-tokens` | 512–16,384 tokens, default 4,096 |

Recording intervals must be nonempty and nonnegative. A memory's recording time is the acceptance time of the first job that brought its revision into this vault. Replaying identical content does not move it. For Markdown, all memories of a new revision get a new recording time; the previous revision stays active until the replacement is lexically ready. Resubmitting older, ready Markdown content can reactivate it. For sessions, search includes all parts through the newest revision with a lexically ready prefix. Each memory keeps the recording time and hash of the part that introduced it. Resubmitting older content does not hide later messages.

Each hit represents one memory. It includes the source key, revision hash and type, recording time, position within its revision, heading (Markdown only), a verbatim excerpt, and `match_methods` (`lexical`, `semantic` or both). Headings and excerpts are each bounded to 512 UTF-8 bytes; the stored memory stays verbatim. The pinned tokenizer counts the complete JSON object, including formatting and metadata, once. `omitted_hits` counts candidates within `limit` left out for the budget. The server keeps a ranked prefix that fits, without shortening hits. It may return fewer hits than the longest fitting prefix or no hits at all.

When semantic search is unavailable, hybrid search returns lexical results with `degraded` containing `code`, `cause` and `retryability`; `degraded` is `null` otherwise. Semantic mode fails with `semantic_search_unavailable` and the same cause. If no active revision matches the filters, semantic mode succeeds with no hits and contacts neither peer. The cause `search_time_exhausted` means the search ran out of time before its next request to a peer; no request timed out. Retry or use a shorter or rarer query. An absent Qdrant collection reports `vector_collection_missing`; searches never create it. A query may queue behind indexing at Ollama and degrade while a large ingestion runs. Active revisions with pending or failed indexing can still match points already present. A nondegraded reply does not certify completeness: use `luggage_job` for readiness.

Search has a 10-second call deadline. A peer can time out earlier so hybrid can still return lexical results; at the deadline, a search still waiting for a slot reports `overloaded` with cause `operation_wait_deadline`, while an already running search reports `operation_deadline`. SQLite can finish work inside one memory before releasing the slot.

## Run under a supervisor

A second server on the same vault is refused with `vault_in_use` until the first process exits, even while it is stopping. The empty `<vault file>.lock` stays behind after a stop; this is normal. Never delete it while a server runs. The lock does not protect against hard links to the vault or file systems without working locks.

On detected workflow abandonment, the server stops accepting requests, shuts down within its deadline and exits non-zero. The next process recovers pending work without needing clients to repeat accepted requests. Run it under a supervisor that restarts failures with a delay. Requests sent before recovery finishes wait; if no reply arrives, replay the identical ingestion request with the same request ID. A normal SIGTERM exits zero unless abandonment is also detected.

Restarts do not cure a repeating permanent `storage_*` failure. Stop the supervisor, keep the vault and inspect the logged cause.

For macOS, save this as `~/Library/LaunchAgents/local.luggage.plist`. Adjust the absolute binary, config and log paths. Create the private log directory first.

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>local.luggage</string>
  <key>ProgramArguments</key><array>
    <string>/Users/me/.local/bin/luggage</string><string>serve</string>
    <string>--config</string><string>/Users/me/.config/luggage/server.toml</string>
  </array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict>
  <key>ThrottleInterval</key><integer>10</integer>
  <key>StandardErrorPath</key><string>/Users/me/.config/luggage/server.log</string>
</dict></plist>
```

Load with `launchctl bootstrap "gui/$(id -u)" "$HOME/Library/LaunchAgents/local.luggage.plist"`. Unload with `launchctl bootout "gui/$(id -u)/local.luggage"`.

Inspect the stderr log if restarts repeat. `workflow_abandoned` means recovery must continue in a fresh process. `workflow_identity_changed` means remove overrides of `DBOS__APPVERSION` and `DBOS__VMID`. `workflow_pool_failed`, `workflow_build_failed`, `workflow_launch_failed`, `workflow_reconciliation_failed`, `workflow_startup_deadline`, `workflow_startup_task_failed` and `workflow_runtime_unavailable` can prevent admission from opening. A startup `storage_*` cause with operation `extract` or `semantic` means a vault read failed while checking stored workflow history or during reconciliation. Inspect vault access, free disk space and other processes holding the database. The 30-second engine launch deadline includes checking stored workflow history. The pending-job scan and each job repair have separate deadlines; a large backlog can take longer. `workflow_start_failed` means a job was accepted or a retry committed, but scheduling hit a retryable error.

`workflow_identity_incompatible` means a stored workflow ID or name is unrecognized, or the workflow's application version doesn't match this binary. The server refuses to start without running that work. If the ID and name are valid, a finished or cancelled workflow, or one that exhausted its recovery attempts, can have a different version only if no vault work is pending for that attempt. The vault may have saved the work during shutdown, or a newer retry may own it. A finished workflow can still block startup if, for example, the vault could not record its failure. If the diagnostic carries a job fingerprint, use it to locate the affected job, confirm which binary wrote the work, and run the matching version until the pending work finishes. Otherwise, preserve the vault and report the problem. `workflow_state_incompatible` means the workflow state, executor or queue is not recognized. For either cause, if the matching binary still refuses, preserve the vault and report the failure fingerprints; do not edit workflow rows in place. `workflow_reconciliation_task_failed` means a vault read task stopped unexpectedly; if restarting does not help, preserve the vault and report the failure and any adjacent panic event.

## Diagnose failures

For failures, inspect `error.code` and `error.cause`, then decide using `error.retryability` and `error.effect`. `not_applied` means this attempt did not write; an earlier attempt with the same request ID may still commit. If `luggage_ingest` reports `unknown` or you get no reply, replay the identical request with the same request ID: when it succeeds, you get the existing job or a new acceptance, never two jobs. If retry reports `unknown` or you get no reply, look up the job first: the reset may have committed. If it stays pending without progress, restart the server. Repeating retry leaves pending and ready revisions alone. Job lookup without the retry flag and search never write. Never repeat an applied write under a new ID.

Failure events carry `request_id_sha256`, `job_id_sha256` or `revision_id_sha256` when those IDs are known. Look up a revision ID as `revisions.id` in a copy of the vault; use `printf %s "$ID" | shasum -a 256` to find an ID's events.
