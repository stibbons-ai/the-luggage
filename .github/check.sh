#!/usr/bin/env bash
set -euo pipefail

export CARGO_BUILD_WARNINGS=deny

printf '%s\n' '::group::Dependency policy'
# Disposable arm64 macOS VMs do not run setup actions.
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
