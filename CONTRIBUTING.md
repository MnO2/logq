# Contributing to logq

## Repository layout

```text
src/                    the logq crate
  main.rs               CLI (clap): query, explain, schema; table specs, threads, memory budget
  app.rs                parse → plan → execute orchestration, output formats, diagnostics
  syntax/               AST, nom parser, desugaring (BETWEEN, COALESCE, NULLIF)
  logical/              logical plan, HAVING binding, physical plan construction
  execution/            row (RecordStream) and batch (BatchStream) operators, readers,
                        parallel scans and aggregation, sorting, memory accounting
  functions/            scalar function registry and implementations
  simd/                 bitmaps, selection vectors, padded columns, typed kernels
  common/               runtime Value and shared types
tests/                  integration tests (CLI, pipelines, conformance, differential test)
  conformance/          PartiQL examples adapted from partiql-tests, with explicit skips
  verified_semantics.rs regression tests for the defects found by the Lean model
  lean_differential.rs  random queries on every pipeline against the Lean model
lean/                   Lean 4 model, proofs and the logq-model reference interpreter
benches/                Criterion microbenchmarks (most need --features bench-internals)
examples/               diagnostic probes (bench-internals) and example format files
scripts/
  bench_e2e/            answer-checked end-to-end benchmark harness (Python)
  verify.sh             Lean proofs + full test suite with the differential test required
fuzz/                   cargo-fuzz target for the parser
data/                   small sample logs used by tests and examples
docs/                   guides, performance reports, proposals, design history (see docs/README.md)
```

## Workflow

* Write the test first, then the implementation. A semantic change needs a test that runs on
  the row, batch and parallel pipelines (see `tests/verified_semantics.rs` for the helper).
* Keep the execution invariants in [CLAUDE.md](CLAUDE.md): NULL/MISSING, field presence,
  numeric types and output order are the same on every pipeline and thread setting; runtime
  numbers are Int64/Float64; LIMIT stays demand-driven; input files do not change during
  a query; `--max-memory` covers every materializing operator.
* When a change touches semantics that the Lean model covers, update the model (each Lean
  definition names the Rust item it models; see section 9 of
  [docs/verification.md](docs/verification.md)) and run `./scripts/verify.sh`.
* Record user-visible changes under an `Unreleased` heading in [CHANGELOG.md](CHANGELOG.md).

## Checks

The CI surface:

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --all-features
cargo check --all-features
python3 -m unittest discover -s scripts/bench_e2e -p 'test_*.py'   # when scripts change
./scripts/verify.sh                                                  # Lean proofs + differential test
```

Rust 1.85 is the minimum supported version (CI checks it). The Lean toolchain is pinned in
`lean/lean-toolchain` and installed by [elan](https://github.com/leanprover/elan). Benchmarks
must validate their answers before timings are accepted, and a new run goes into a new result
directory; see [scripts/bench_e2e/README.md](scripts/bench_e2e/README.md). Parser fuzzing is
described in [fuzz/README.md](fuzz/README.md).

## Releases

1. Bump `version` in `Cargo.toml`, refresh `Cargo.lock`, and turn the CHANGELOG's
   `Unreleased` headings into `###` sections under `## X.Y.Z - YYYY-MM-DD`.
2. Commit as `release: prepare version X.Y.Z`, tag `vX.Y.Z`, push the branch, then the tag.
   The tag runs `.github/workflows/release.yml` (dist), which builds the archives and
   installers and creates the GitHub release.
3. Publish to crates.io from a clean `git worktree` checked out at the tag, so that untracked
   files are not packaged. The crate excludes `benches/`, `data/` and `lean/`.
