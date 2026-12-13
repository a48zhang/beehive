#!/usr/bin/env bash
# Build both process boundaries before running cross-package integration tests.
set -euo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
node --test "$root"/cloudflare/test/*.test.mjs
if [[ -z "${CARGO:-}" ]]; then
  CARGO="$(command -v cargo || true)"
  if [[ -z "$CARGO" && -x "$HOME/.cargo/bin/cargo" ]]; then CARGO="$HOME/.cargo/bin/cargo"; fi
fi
: "${CARGO:?Install Rust or set CARGO to its executable path}"
target="${CARGO_TARGET_DIR:-$root/target}"
if [[ "$target" != /* ]]; then target="$root/$target"; fi
export CARGO_TARGET_DIR="$target"
export BEEHIVE_TEST_BIN="$target/debug/beehive"
"$CARGO" build --workspace --all-features --bins --locked
"$CARGO" test --workspace --all-features --locked "$@"
