#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo clippy --locked --workspace --lib --bins --all-features -- -D warnings -D clippy::panic -D clippy::unwrap_used -D clippy::expect_used
cargo test --locked --workspace
cargo build --locked --release --bin telostate
binary="${CARGO_TARGET_DIR:-target}/release/telostate"
case "$binary" in
  /*) ;;
  *) binary="$PWD/$binary" ;;
esac
TELOSTATE_TEST_BIN="$binary" go -C sdk/go test -count=1 -v ./...
