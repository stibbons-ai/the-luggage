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

To recover originals from a version 1 vault, open the copy with SQLite. Use `job_revisions` to find each job's revisions: `revisions.original` holds the original bytes, and `revisions.source_id` matches `sources.id` to give you `sources.key`. Export each original with `writefile()` in the `sqlite3` shell or with a SQLite library; printing it in the shell adds a newline and can escape control characters. After ingesting, check that each `sha256` in the new receipt equals `lower(hex(revisions.hash))`. A source can have several revisions. Recreate the old jobs in ascending `jobs.rowid` order, one ingestion request per job, to get new job IDs. Putting several revisions of one source in one request is refused with cause `duplicate_source`; replaying jobs out of order can make an older revision the newest. Do not sort by `revisions.id` (returning content reuses its revision) or `accepted_at_unix_ms` (times can tie or go backwards).

Configure exactly one vault and one token reference (`token_file` or `token_env`, which names an environment variable). No inline tokens. Restart after config changes. For network access, terminate HTTPS at a reverse proxy and set `allowed_hosts` before `[vaults.*]` in `server.toml` to the hostnames the proxy forwards. `localhost`, `127.0.0.1` and `::1` remain allowed for the local CLI; any other loopback address, such as `127.0.0.2`, needs its own entry. Requests with an `Origin` header are refused.

Save `$HOME/.config/luggage/client.toml`:

```toml
url = "http://127.0.0.1:7414/mcp" # default
token_file = "/Users/me/.config/luggage/token"
```

The CLI only connects to plain HTTP on loopback. `serve` and `job` both accept `--config P` to select a different file.

Start with `luggage serve`. It logs JSON events to stderr; keep reading them, because events are dropped while stderr is full. Connect an MCP client to `/mcp` using `Authorization: Bearer <token>` and call `luggage_ingest` with a caller-generated request ID and the original text for every source. For example:

```sh
printf 'Authorization: Bearer %s\n' "$(cat "$HOME/.config/luggage/token")" |
  curl -sS -H @- -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' \
    --data '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"luggage_ingest","arguments":{"request_id":"note-001","sources":[{"key":"example/note","content":"Hello\n"}]}}}' \
    http://127.0.0.1:7414/mcp
```

A receipt in `result.structuredContent` confirms custody of the listed originals, not search readiness. Keep the request ID across retries: identical keys and content return the same job; different input returns `request_conflict`. A request body larger than 32 MiB is refused with `payload_too_large`.

An HTTP/1.x refusal that leaves an unread request body closes the connection. Open a new connection if the response carries `Connection: close`. If you keep uploading more than 64 MiB or for more than 2 seconds after the refusal, you may see a connection error instead of the status. Check the bearer token and request size before retrying; replaying the same input with the same request ID is safe.

Read the job with `luggage job JOB_ID` or `luggage job JOB_ID --json`. JSON mode writes one versioned object to stdout; exit codes are 0 for success, 1 for operation failure, and 2 for usage. MCP `luggage_job` returns the same receipt or tool error.

For failures, inspect `error.code` and `error.cause`, then decide using `error.retryability` and `error.effect`. `not_applied` means this attempt did not write; an earlier attempt with the same request ID may still commit. If `luggage_ingest` reports `unknown` or you get no reply, replay the identical request with the same request ID: when it succeeds, you get the existing job or a new acceptance, never two jobs. `luggage_job` and `luggage job` never write, so you can repeat them even after `unknown`. Never repeat an applied write under a new ID.

Failure events carry `request_id_sha256` and `job_id_sha256` when those IDs are known; use `printf %s "$ID" | shasum -a 256` to find an ID's events.
