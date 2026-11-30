#!/bin/sh
# Check every Lean proof, then run the complete Rust test suite with the differential test
# against the Lean model required rather than optional.
#
#   ./scripts/verify.sh                         # 400 random tables in the differential test
#   LOGQ_DIFF_SCENARIOS=2000 ./scripts/verify.sh
#
# Requirements: a Rust toolchain and elan (https://github.com/leanprover/elan), which installs
# the Lean version pinned in lean/lean-toolchain on first use.
set -eu

cd "$(dirname "$0")/.."

echo "==> lake build (proofs, axiom audit, logq-model)"
(cd lean && lake build)

echo "==> cargo test --all-features (differential test required)"
LOGQ_REQUIRE_LEAN_MODEL=1 LOGQ_DIFF_SCENARIOS="${LOGQ_DIFF_SCENARIOS:-400}" \
    cargo test --all-features

echo "==> all proofs checked and all tests passed"
