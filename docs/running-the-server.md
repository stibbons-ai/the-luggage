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
token_file = "/Users/me/.config/luggage/token"

[vaults.personal]
path = "/Users/me/.config/luggage/vault.sqlite"
```

The vault directory must already exist. A mistyped path to an absent file can create a new, empty vault (`vault_created`); the server refuses foreign files and incompatible vaults. Do not move or delete vault files while the server is running: it can keep accepting submissions into the removed file. If the vault file is missing but its `-wal`, `-shm` or `-journal` file is still there, the server refuses to start with `orphaned_vault_sidecars` and leaves those files alone: restore the vault file next to them, because they can hold accepted originals.

Startup reports `unsupported_vault_schema` for vaults with an older or newer schema version. For a newer vault, run the version that made it instead of setting it aside. For an older vault, stop the server, move the vault file and any matching `-wal`, `-shm` or `-journal` files together to another directory, then restart to create a new vault. Copy the saved files together and keep their original names when moving or copying them. If you rename just the vault file, SQLite ignores the `-wal` and recovery can silently miss accepted originals.

To recover originals from a version 1 or 2 vault, open the copy with SQLite. Use `job_revisions` to find each job's revisions: `revisions.original` holds the original bytes, and `revisions.source_id` matches `sources.id` to give you `sources.key`. Export each original with `writefile()` in the `sqlite3` shell or with a SQLite library; printing it in the shell adds a newline and can escape control characters. Never open a database and WAL from untrusted sources (see [ADR 0034](adr/0034-adopt-durare-after-vault-acceptance.md)).

Keep normal clients disconnected from the new server until the old jobs are recreated and checked. Recreate them in ascending `jobs.sequence` order for version 2, or `jobs.rowid` for version 1. Reuse each job's original `jobs.request_id`; receipts get new job IDs. If a historical job exceeds today's 16-source limit, divide it into consecutive batches. Use its original request ID for the first batch and stable new IDs that do not collide with any saved request ID for the others. Never put two revisions of the same source in the same request. After ingesting, compare each receipt's `sha256` to `lower(hex(revisions.hash))` and check `lexical` readiness. Replaying jobs out of order can make an older revision active. Do not sort by `revisions.id` (returning content reuses its revision) or `accepted_at_unix_ms` (times can tie or go backwards).

Configure exactly one vault and one token reference (`token_file` or `token_env`, which names an environment variable). No inline tokens. Restart after config changes. For network access, terminate HTTPS at a reverse proxy and set `allowed_hosts` before `[vaults.*]` in `server.toml` to the hostnames the proxy forwards. `localhost`, `127.0.0.1` and `::1` remain allowed for the local CLI; any other loopback address, such as `127.0.0.2`, needs its own entry. Requests with an `Origin` header are refused.

Save `$HOME/.config/luggage/client.toml`:

```toml
url = "http://127.0.0.1:7414/mcp" # default
token_file = "/Users/me/.config/luggage/token"
```

The CLI only connects to plain HTTP on loopback. `serve`, `job` and `search` accept `--config P` to select a different file.

Start with `luggage serve`. It logs JSON events to stderr; keep reading them, because events are dropped while stderr is full. Wait for `server_ready` or a successful request: a TCP connection can succeed while startup recovery is still running. Connect an MCP client to `/mcp` using `Authorization: Bearer <token>` and call `luggage_ingest` with a caller-generated request ID and the original text for every source. For example:

```sh
printf 'Authorization: Bearer %s\n' "$(cat "$HOME/.config/luggage/token")" |
  curl -sS -H @- -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' \
    --data '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"luggage_ingest","arguments":{"request_id":"note-001","sources":[{"key":"example/note","content":"Hello\n"}]}}}' \
    http://127.0.0.1:7414/mcp
```

A receipt in `result.structuredContent` confirms custody of the listed originals, not search readiness. Keep the request ID across retries: identical keys and content return the same job and its current readiness; different input returns `request_conflict`. Submit at most 16 sources per job. Larger lists return `invalid_request` with cause `too_many_sources`, permanent and not applied. The separate 32 MiB request body limit returns `payload_too_large`.

An HTTP/1.x refusal that leaves an unread request body closes the connection. Open a new connection if the response carries `Connection: close`. If you keep uploading more than 64 MiB or for more than 2 seconds after the refusal, you may see a connection error instead of the status. Check the bearer token and request size before retrying; replaying the same input with the same request ID is safe.

Read the job with `luggage job JOB_ID` or `luggage job JOB_ID --json`. JSON mode writes one versioned object to stdout; exit codes are 0 for success, 1 for operation failure, and 2 for usage. MCP `luggage_job` returns the same receipt or tool error.

The job's `state` remains `accepted`. Each source has separate `lexical` readiness: `pending`, `ready` or `failed`. The job is pending while any source is pending. Otherwise it is failed if any source failed, and ready only when all are ready. Retry of a failed revision is not supported yet; accepting the same content does not reset it. Look for `extract` and `fail_revision` events to distinguish extraction errors from errors recording failure. Events tied to a specific revision include its fingerprint, without logging its content.

Indexing a file with many Markdown sections can block new submissions. In one measurement, indexing 200,000 sections delayed a submission by 4.2 s; at 1.6 million sections a submission returned `deadline_exceeded` with effect `unknown` after 10 s. Replay the identical request with the same request ID afterwards. Re-ingesting a growing 2.3–3.7 MB transcript with 2,500–4,000 sections delayed small submissions by up to 6.6 s; none failed. If one extraction holds the vault's write lock long enough, Durare can exhaust its recovery claim retries, causing the server to exit as abandoned and the supervisor's restart to recover accepted work. [Issue #11](https://github.com/stibbons-ai/the-luggage/issues/11) tracks batched extraction.

Search with `luggage search "hello world" --json` or call MCP `luggage_search` with `{"query":"hello world","mode":"lexical"}`. The query limit is 4,096 UTF-8 bytes. All words must match. Punctuation separates words; words in the same whitespace-delimited term must be adjacent and in order. A term without spaces can contain up to 32 tokens. Longer terms return `invalid_request` with cause `search_term_too_long`: put spaces between the parts or search for a shorter piece. Case and diacritics are ignored (`C++` finds `C`). To search for a literal option, put `--` before the query, as in `luggage search -- --config --json`. Search returns up to ten memories from active revisions, with source key and revision hash, section position and heading, a verbatim excerpt, and match method `lexical`. Headings and excerpts are each bounded to 512 UTF-8 bytes in the reply; the stored memory stays verbatim. The previous revision stays active until its replacement is ready; submitting already-ready content can reactivate it.

A running search stops at its 10-second deadline with `operation_deadline`. SQLite can finish work inside one memory before it releases the search slot. Repeating the same query is likely to be slow again; try a shorter or rarer term.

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

Inspect the stderr log if restarts repeat. `workflow_abandoned` means recovery must continue in a fresh process. `workflow_identity_changed` means remove overrides of `DBOS__APPVERSION` and `DBOS__VMID`. `workflow_pool_failed`, `workflow_build_failed`, `workflow_launch_failed`, `workflow_reconciliation_failed`, `workflow_startup_deadline`, `workflow_startup_task_failed` and `workflow_runtime_unavailable` can prevent admission from opening. A startup `storage_*` cause with operation `extract` means a vault read failed during reconciliation. Inspect vault access, free disk space and other processes holding the database. The startup deadline applies separately to engine launch, the pending-job scan and each job repair; a large backlog can take longer. `workflow_start_failed` means a job was accepted but scheduling hit a retryable error.

`workflow_identity_incompatible` means a stored workflow name or application version doesn't match this binary. Confirm which binary last wrote the vault and use the matching version. `workflow_state_incompatible` means the workflow state, executor or queue is not recognized. For either cause, if the matching binary still refuses, preserve the vault and report the failure fingerprints; do not edit workflow rows in place. `workflow_reconciliation_task_failed` means a vault read task stopped unexpectedly; if restarting does not help, preserve the vault and report the failure and any adjacent panic event.

## Diagnose failures

For failures, inspect `error.code` and `error.cause`, then decide using `error.retryability` and `error.effect`. `not_applied` means this attempt did not write; an earlier attempt with the same request ID may still commit. If `luggage_ingest` reports `unknown` or you get no reply, replay the identical request with the same request ID: when it succeeds, you get the existing job or a new acceptance, never two jobs. Job lookup (`luggage_job`, `luggage job`) and search (`luggage_search`, `luggage search`) never write, so you can repeat them even after `unknown`. Never repeat an applied write under a new ID.

Failure events carry `request_id_sha256`, `job_id_sha256` or `revision_id_sha256` when those IDs are known. Look up a revision ID as `revisions.id` in a copy of the vault; use `printf %s "$ID" | shasum -a 256` to find an ID's events.
