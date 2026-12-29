#!/usr/bin/env bash
# Local pre-commit gate: runs all CI jobs in .github/workflows/ci.yml plus
# local feature-gated diagnostic telemetry clippy/tests and analyzer tests
# (AGENTS.md §4). Every step must pass; the script stops at the first failure.
set -euo pipefail
cd "$(dirname "$0")/.."

step() { printf '\n== %s\n' "$*"; }

step "fmt"
cargo fmt --all -- --check

step "clippy (warnings denied)"
cargo clippy --workspace --all-targets --locked -- -D warnings

step "tests"
cargo test --workspace --locked

step "diag-batch-telemetry clippy & tests (feature-gated)"
cargo clippy -p expanse-kv --all-targets --features diag-batch-telemetry --locked -- -D warnings
cargo test -p expanse-kv --features diag-batch-telemetry --locked --lib router::tests::diag_batch_telemetry
cargo test -p expanse-kv --features diag-batch-telemetry --locked --test server_integration diag_batch_telemetry
python3 scripts/test_analyze_issue117_diag.py

step "expanse-kv-core without std"
cargo check -p expanse-kv-core --no-default-features --locked

step "docs (warnings denied)"
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked

step "discipline"
if command -v discipline >/dev/null 2>&1; then
  # Committed changes against main, judged by main's policy as CI judges
  # them. Commit first: uncommitted edits are not part of this check.
  discipline check --base origin/main --policy-from base
else
  # Not a pass: CI runs the same gates and will report what this step did not.
  echo "NOT RUN: discipline is not on PATH (https://github.com/orieg/discipline)" >&2
fi

printf '\ngate.sh: all steps that ran passed\n'
