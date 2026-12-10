# Contributing to logq

## Repository Layout

```text
src/                    the logq crate
  main.rs               CLI (clap): query, explain, schema; table specs, threads, memory budget
  app/                  parse → plan → execute orchestration, batch-native output, diagnostics
  syntax/               AST, nom parser, desugaring (BETWEEN, COALESCE, NULLIF)
  logical/              logical plan, HAVING binding, verified optimizer passes, physical conversion
  execution/            row (RecordStream) and batch (BatchStream) operators, readers,
                        morsel-parallel pipeline (pipeline/), batch_groupby/, batch_hash_join/,
                        LZ4 external spill (spill/, sort_spill.rs), memory accounting
  functions/            scalar function registry and implementations
  simd/                 bitmaps, selection vectors, padded columns, typed kernels
  common/               runtime Value and shared types
tests/                  integration tests (CLI, pipelines, conformance, differential test)
  conformance/          PartiQL examples adapted from partiql-tests, with explicit skips
  verified_semantics.rs regression tests for verified semantics and defects caught by Lean
  lean_differential.rs  random queries on row, batch, parallel, and spilled pipelines vs Lean
lean/                   Lean 4 formal model, proofs, axiom audit, and logq-model interpreter
benches/                Criterion microbenchmarks (require --features bench-internals)
examples/               diagnostic probes (bench-internals) and example format files
scripts/
  bench_e2e/            answer-checked end-to-end benchmark harness (Python)
  verify.sh             Lean proofs + full test suite with the differential test required
fuzz/                   cargo-fuzz targets (parse_query, json_scan, canonical_json)
data/                   small sample logs used by tests and examples
docs/                   guides, dated performance reports, specifications (see docs/README.md)
```

## Workflow

* Write tests before implementation. Semantic changes need tests across row, batch, parallel, and (where stateful) spilled pipelines (see `tests/verified_semantics.rs`).
* Preserve the execution invariants in [CLAUDE.md](CLAUDE.md): `NULL`/`MISSING`, field presence, exact `Int64`/`Float64` numeric semantics, demand-driven `LIMIT`/`OFFSET`, bounded queues, and `--max-memory` accounting.
* When a change touches semantics modelled in `lean/`, update the Lean definitions and proofs, verify axiom hygiene in `lean/Logq/Audit.lean`, and run `./scripts/verify.sh`.
* Record user-visible changes under `Unreleased` in [CHANGELOG.md](CHANGELOG.md).

## Checks

Core CI surface:

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
python3 -m unittest discover -s scripts/bench_e2e -p 'test_*.py'   # when scripts change
./scripts/verify.sh                                                # Lean proofs + differential test
```

Under cargo, `.cargo/config.toml` sets `LOGQ_STDIN_ROW_READER=1`, which keeps standard input on the row reader: the integration tests use the stdin row pipeline as their reference for every other pipeline. Tests of the batch stdin path remove it (`tests/stdin_execution.rs`).

Rust 1.85 is the MSRV (checked in CI). The Lean toolchain is pinned in `lean/lean-toolchain` and managed by [elan](https://github.com/leanprover/elan). Benchmarks must validate answers before accepting timings, and new runs go into new result directories; see [scripts/bench_e2e/README.md](scripts/bench_e2e/README.md).

## Releases

1. Bump `version` in `Cargo.toml`, refresh `Cargo.lock`, and promote `Unreleased` sections in `CHANGELOG.md` under `## X.Y.Z - YYYY-MM-DD`.
2. Commit as `release: prepare version X.Y.Z`, tag `vX.Y.Z`, push the branch, then the tag (triggers `.github/workflows/release.yml`).
3. Publish to crates.io from a clean `git worktree` at the tag so untracked files are never packaged (`benches/`, `docs/`, `fuzz/`, `lean/`, `scripts/`, and `tests/` are excluded from the crate via `Cargo.toml`, while `data/` is kept for unit tests).
