#!/usr/bin/env bash
# Build a disposable control from a committed revision. Only stdout is the binary path.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
rev=$(git rev-parse --verify "${1:-HEAD}^{commit}")
root=$(mktemp -d "${TMPDIR:-/tmp}/logq-control.XXXXXXXX")
echo "Reference revision $rev in $root" >&2
git archive "$rev" | tar -x -C "$root"
cd "$root"
python3 - <<'PY'
from pathlib import Path

path = Path("src/logical/optimizer.rs")
head, marker, body = path.read_text().partition("pub(crate) fn optimize_plan(node: Node) -> Node {")
for rule in ("push_limit_into_union_all", "push_having_below_groupby", "push_filters_below_joins"):
    call = f"    let node = {rule}(node);\n"
    if not marker or body.count(call) != 1:
        raise SystemExit(f"Unexpected optimizer layout for {rule}. Inspect the reference build.")
    body = body.replace(call, "")
path.write_text(head + marker + body)
PY
cargo build --locked --all-features --bin logq --target-dir "$root/target" >&2
echo "$root/target/debug/logq"
