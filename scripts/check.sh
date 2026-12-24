#!/usr/bin/env bash
# Workspace gate: spec ledger, tests, clippy, fmt, and the release gates.
#
#   scripts/check.sh           everything, then scripts/check-reader.sh
#   scripts/check.sh --ci      what .github/workflows/core.yml runs: every
#                              correctness gate, including the crash gate,
#                              but not the performance gates (their
#                              baselines were recorded on one machine; see
#                              docs/baseline_0.4.1.md) and not the reader
#                              gate (reader.yml runs it)
set -euo pipefail

cd "$(dirname "$0")/.."

ci=0
if [[ "${1:-}" == "--ci" ]]; then
  ci=1
fi

cargo test -p infinite-db --offline --test spec rebuild
cargo test -p infinite-db --offline --features server --test spec
cargo test -p infinite-db --offline --features server --test server_executor --test server_wire
cargo clippy -p infinite-db --all-targets --offline --features server -- -D warnings
# --all-features: without it most reader tests are compiled out.
cargo test --workspace --all-features
# The same tests on encrypted databases (D-050-90).
INFINITE_DB_TEST_ENCRYPTION=1 cargo test -p infinite-db --all-features
# And with the index rows of sealed blocks on disk (D-050-88).
INFINITE_DB_TEST_CATALOGUE=1 cargo test -p infinite-db --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo fmt --all --check
cargo test -p infinite-db --release --offline --test crash_checkpoint concurrent_commits_and_seals_survive_unsynced_crash -- --ignored --test-threads=1
if [[ "$ci" -eq 0 ]]; then
  cargo test -p infinite-db --release --offline --test reader_clone_gate -- --ignored --test-threads=1
  cargo test -p infinite-db --release --offline --test memory_gate -- --ignored --test-threads=1
  cargo test -p infinite-db --release --offline --test scale_gate -- --test-threads=1 commit_p50_at_100k_ids_is_at_most_twice_1k commits_to_one_id a_claim_with_many_endpoints
fi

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

missing=0
while IFS= read -r name; do
  if ! grep -R -q -F "fn ${name}(" crates/infinite-db/tests/spec; then
    echo "core spec row has no tests/spec function: ${name}" >&2
    missing=1
  fi
done < <(awk -F'|' '
  function trim(s) {
    gsub(/^[ \t]+|[ \t]+$/, "", s)
    return s
  }
  /^\|/ {
    file = trim($2)
    test = trim($3)
    status = trim($4)
    if (file == "" || file == "file" || file ~ /^-+$/) next
    if (status == "core") print test
  }
' "$ledger")
if [[ "$missing" -ne 0 ]]; then
  exit 1
fi

# A core spec row whose body is a single function call is an alias, not a test.
python3 - <<'PY'
import re
from pathlib import Path
root = Path("crates/infinite-db/tests/spec")
call = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\([^;]*\);\s*$")
bad = []
for path in root.rglob("*.rs"):
    text = path.read_text(encoding="utf-8")
    for match in re.finditer(r"#\[test\]\s*fn\s+([A-Za-z0-9_]+)\s*\(\s*\)\s*\{", text):
        start = match.end()
        depth = 1
        i = start
        while i < len(text) and depth:
            if text[i] == "{":
                depth += 1
            elif text[i] == "}":
                depth -= 1
            i += 1
        body = text[start:i-1].strip()
        if call.match(body):
            bad.append(f"{path}:{match.group(1)}")
if bad:
    print("spec test body is a single call:", file=__import__("sys").stderr)
    print("\n".join(bad), file=__import__("sys").stderr)
    raise SystemExit(1)
print("spec tests have no single-call bodies")
PY

if [[ "$ci" -eq 0 ]]; then
  bash scripts/check-reader.sh
fi
