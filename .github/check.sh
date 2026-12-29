#!/usr/bin/env bash
set -euo pipefail

export CARGO_BUILD_WARNINGS=deny

printf '%s\n' '::group::Dependency policy'
# Both hosted and disposable macOS runners use arm64.
if ! command -v bun >/dev/null; then
  dir=$(mktemp -d)
  trap 'rm -rf "$dir"' EXIT
  curl -fsSL --max-time 60 https://github.com/oven-sh/bun/releases/download/bun-v1.4.5/bun-darwin-aarch64.zip -o "$dir/bun.zip"
  echo "b5d6bc2e13caf14e57c89661e89efd073ff16165b41bfe43882616410609cd10  $dir/bun.zip" | shasum -a 256 -c -
  unzip -q "$dir/bun.zip" -d "$dir"
  export PATH="$dir/bun-darwin-aarch64:$PATH"
fi
bun .github/dependency-policy.mjs
printf '%s\n' '::endgroup::'

printf '%s\n' '::group::Format'
cargo fmt --all -- --check
printf '%s\n' '::endgroup::'

printf '%s\n' '::group::Clippy'
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
printf '%s\n' '::endgroup::'

printf '%s\n' '::group::Tests'
cargo test --workspace --all-features --locked
printf '%s\n' '::endgroup::'

if [[ ${RUNNER_OS:-} == macOS || ${LUGGAGE_REAL_QDRANT:-} == 1 ]]; then
  printf '%s\n' '::group::Real Qdrant'
  (
    one_contract() {
      local output status
      output=$(cargo test --locked "$@" -- --ignored --exact) || {
        status=$?
        printf '%s\n' "$output"
        return "$status"
      }
      printf '%s\n' "$output"
      if ! grep -Fxq 'running 1 test' <<<"$output" ||
         ! grep -q '^test result: ok\. 1 passed; 0 failed; 0 ignored;' <<<"$output"; then
        printf 'Expected exactly one passing contract: %s\n' "$*" >&2
        return 1
      fi
    }

    peer_dir=$(mktemp -d)
    peer_pid=
    trap '
      if [[ -n $peer_pid ]]; then
        kill "$peer_pid" 2>/dev/null || true
        wait "$peer_pid" 2>/dev/null || true
      fi
      rm -rf "$peer_dir"
    ' EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    curl -fsSL --max-time 120 https://github.com/qdrant/qdrant/releases/download/v1.21.0/qdrant-aarch64-apple-darwin.tar.gz -o "$peer_dir/qdrant.tar.gz"
    echo "42fa18e85665494fa2df53581f7ef109a3a80b09ff3442e635ca7968cf1ee7b7  $peer_dir/qdrant.tar.gz" | shasum -a 256 -c -
    tar -xzf "$peer_dir/qdrant.tar.gz" -C "$peer_dir"
    port=$(bun -e 'const listener = Bun.listen({hostname:"127.0.0.1",port:0,socket:{data(){}}}); console.log(listener.port); listener.stop(true)')
    export LUGGAGE_TEST_QDRANT_URL="http://127.0.0.1:$port"
    (
      cd "$peer_dir"
      exec env -i PATH="$PATH" HOME="$peer_dir" \
        QDRANT__SERVICE__HOST=127.0.0.1 QDRANT__SERVICE__HTTP_PORT="$port" \
        QDRANT__SERVICE__GRPC_PORT=0 QDRANT__STORAGE__STORAGE_PATH="$peer_dir/storage" \
        ./qdrant --disable-telemetry
    ) >"$peer_dir/qdrant.log" 2>&1 &
    peer_pid=$!
    for ((attempt=0; attempt<40; attempt++)); do
      if ! kill -0 "$peer_pid" 2>/dev/null; then
        break
      fi
      if curl -fsS --noproxy '*' --max-time 1 "$LUGGAGE_TEST_QDRANT_URL/readyz" >/dev/null 2>&1; then
        one_contract -p luggage-qdrant --test contract real_qdrant_contract
        one_contract -p the-luggage --test server semantic::stores_semantic_points_through_real_qdrant
        exit
      fi
      sleep 0.25
    done
    cat "$peer_dir/qdrant.log" >&2
    exit 1
  )
  printf '%s\n' '::endgroup::'
fi
