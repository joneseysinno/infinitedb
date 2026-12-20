#!/usr/bin/env bash
# Publish gate for infinite-db-reader: G-R-PUBLISH in
# crates/infinite-db-reader/docs/READERS_SEMANTICS.md.
set -euo pipefail

cd "$(dirname "$0")/.."

cargo fmt -p infinite-db-reader -- --check
cargo clippy -p infinite-db-reader --all-features --all-targets -- -D warnings
RUSTFLAGS="-D warnings" cargo hack check -p infinite-db-reader --feature-powerset --depth 2 --no-dev-deps
cargo test -p infinite-db-reader --all-features
RUSTDOCFLAGS="-D warnings" cargo doc -p infinite-db-reader --all-features --no-deps
cargo +1.85 check -p infinite-db-reader --all-features
# Package vkey and the core with the reader so cargo resolves each
# requirement from the packaged crate, even before that version is on
# crates.io.
cargo package -p infinite-db-vkey -p infinite-db -p infinite-db-reader --allow-dirty
target_dir="${CARGO_TARGET_DIR:-target}"
pkg=("${target_dir}"/package/infinite-db-reader-*)
# The extract lives under the cargo target dir. trybuild leaves those
# diagnostics absolute, so the pinned stderr only matches outside it.
stage="$(mktemp -d)"
cp -a "${pkg[0]}" "${stage}/crate"
core=("${target_dir}"/package/infinite-db-[0-9]*/)
cp -a "${core[0]}" "${stage}/core"
vkey=("${target_dir}"/package/infinite-db-vkey-[0-9]*/)
cp -a "${vkey[0]}" "${stage}/vkey"
# Until the core version is published, test the extract against the
# packaged core, not the workspace copy. The patch goes in the manifest,
# not --config, so trybuild's generated projects inherit it too.
printf '\n[patch.crates-io]\ninfinite-db = { path = "%s" }\ninfinite-db-vkey = { path = "%s" }\n' \
  "${stage}/core" "${stage}/vkey" >> "${stage}/crate/Cargo.toml"
(cd "${stage}/crate" && cargo test --all-features)
rm -rf "${stage}"
