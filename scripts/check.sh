#!/usr/bin/env bash
# Workspace gate until CI exists: tests, clippy, and an assigned spec ledger.
set -euo pipefail

cd "$(dirname "$0")/.."

cargo test -p infinite-db --offline --test spec rebuild
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

ledger="docs/spec_ledger.md"
if [[ ! -f "$ledger" ]]; then
  echo "missing $ledger" >&2
  exit 1
fi

awk -F'|' '
  function trim(s) {
    gsub(/^[ \t]+|[ \t]+$/, "", s)
    return s
  }
  /^\|/ {
    file = trim($2)
    status = trim($4)
    if (file == "" || file == "file" || file ~ /^-+$/) next
    if (status != "core" && status != "reader" && status != "retired" && status != "sync") {
      print "unassigned spec-ledger row:" $0 > "/dev/stderr"
      bad = 1
      next
    }
    n++
  }
  END {
    if (bad) exit 1
    if (n < 1) {
      print "spec ledger has no rows" > "/dev/stderr"
      exit 1
    }
    print "spec ledger rows assigned:", n
  }
' "$ledger"
