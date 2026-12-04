#!/usr/bin/env bash
# Publish gate for infinite-db-reader. See docs/READERS_PUBLISH_PLAN.md.
set -euo pipefail

cd "$(dirname "$0")/.."

cargo fmt -p infinite-db-reader -- --check
cargo clippy -p infinite-db-reader --all-features --all-targets -- -D warnings
RUSTFLAGS="-D warnings" cargo hack check -p infinite-db-reader --feature-powerset --depth 2 --no-dev-deps
cargo test -p infinite-db-reader --all-features
RUSTDOCFLAGS="-D warnings" cargo doc -p infinite-db-reader --all-features --no-deps
cargo +1.85 check -p infinite-db-reader --all-features
cargo package -p infinite-db-reader --allow-dirty
target_dir="${CARGO_TARGET_DIR:-target}"
pkg=("${target_dir}"/package/infinite-db-reader-*)
# The extract lives under the cargo target dir. trybuild leaves those
# diagnostics absolute, so the pinned stderr only matches outside it.
stage="$(mktemp -d)"
cp -a "${pkg[0]}" "${stage}/crate"
(cd "${stage}/crate" && cargo test --all-features)
rm -rf "${stage}"
