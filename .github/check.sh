#!/usr/bin/env bash
set -euo pipefail

export CARGO_BUILD_WARNINGS=deny

printf '%s\n' '::group::Format'
cargo fmt --all -- --check
printf '%s\n' '::endgroup::'

printf '%s\n' '::group::Clippy'
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
printf '%s\n' '::endgroup::'

printf '%s\n' '::group::Tests'
cargo test --workspace --all-features --locked
printf '%s\n' '::endgroup::'
