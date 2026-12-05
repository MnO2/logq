# logq — PartiQL Query Engine for Server Logs

## Project Overview
logq is a Rust CLI tool implementing a PartiQL subset for ELB, ALB, S3, Squid,
JSONL, CLF, combined, and custom regex logs. The CLI also supports gzip input,
sharded tables, and a soft retained-state memory budget. Rust 1.85 is the MSRV.

## Architecture
- **Parser** (`src/syntax/`): nom-based parser producing AST nodes
- **Logical Planner** (`src/logical/`): AST → logical plan tree
- **Physical Executor** (`src/execution/`): Pull execution through `RecordStream` and typed `BatchStream` operators, with selective parallel scans and worker-local aggregation
- **Common Types** (`src/common/`): `Value` enum, type definitions shared across layers
- **Functions** (`src/functions/`): Scalar registry and bound function handles
- **Typed kernels** (`src/simd/`): Bitmaps, selection vectors, padded columns, numeric kernels
- **Lean model** (`lean/`): Proved semantics and the differential-test reference interpreter

See `docs/architecture.md` for current pipeline selection, source ownership,
numeric representation, and memory behavior.

## Implementation Plan
Historical designs and phased plans live in `docs/plans/`. They explain prior
decisions but are not a current feature checklist. Use current code, regression
tests, `tests/conformance/`, and CHANGELOG.md to establish implemented behavior.

## Rules
- Run `cargo test` before every commit
- Never commit code that breaks existing passing tests
- Write tests BEFORE implementation (test-first)
- Commit after every meaningful unit of work
- Update CHANGELOG.md after completing each sub-phase item

## Out of Scope
PIVOT, Ion literals, bag literals (`<<>>`), correlated subqueries, window functions, schema-based type checking.

## Test Oracle
- Spec examples from PartiQL Specification PDF as ground truth
- Hand-crafted edge cases for log-domain behavior
- Existing unit, integration, conformance, property, and benchmark-harness tests must not regress

## Verification

Run `cargo fmt --all -- --check`, `cargo clippy --all-targets -- -D warnings`,
`cargo test --all-features`, and `cargo check --all-features` for the core CI
surface. Changes to benchmark scripts also require
`python3 -m unittest discover -s scripts/bench_e2e -p 'test_*.py'`.
Feature-gated probes and Criterion benchmarks require `--features bench-internals`.
See `fuzz/README.md` for the separate nightly parser-fuzz workflow.

The Lean model in `lean/` (see `docs/verification.md`) proves the core semantics and
compiles to the reference interpreter of `tests/lean_differential.rs`. After changing
semantics it covers (predicates, comparisons, LIKE, aggregation, sorting, bitmaps), update
the Lean definition that names the Rust item and run `./scripts/verify.sh`
(`lake build` + `cargo test --all-features` with the differential test required). Add a
regression test to `tests/verified_semantics.rs` for every defect the model exposes.

## Execution invariants

- Preserve NULL/MISSING, field presence, numeric types, and output ordering across row/batch paths and thread settings.
- Runtime numbers are signed Int64 and IEEE 754 binary64 Float64. Cross-type numeric equality, hashing, grouping, joins, and ordering are unified without rounding `i64` through `f64` (`Int64(n) == Float64(n as f64)`, `Int64(0) == Float64(0.0) == Float64(-0.0)`); integer-only `SUM` uses checked `i128` accumulation with checked `Int64` finalization, while mixed/float `SUM` and `AVG` return `Float64`; JSON/input parsers reject integers outside `i64::MIN..=i64::MAX` and non-finite floats (including in pruned/ignored fields) and use exact binary64 round-trip parsing (`serde_json` `float_roundtrip`). Do not silently introduce different precision in optimized kernels or benchmark oracles.
- Required-field pruning reduces retained values; it must still validate ignored JSON values in consumed lines.
- LIMIT must remain demand-driven where later input or expression errors would otherwise become observable.
- Input files must not change during a query. Plain files are read at offsets through per-worker windows (`FileRangeReader`), never memory-mapped; a range reader must yield exactly the bytes of `aligned_range`. Parallel queues and cancellation must remain bounded and must not hide earlier errors.
- `--max-memory` estimates retained execution state, not process RSS or output buffers. New materializing operators must share the query tracker. A full `ORDER BY` spills sorted runs past the budget (`sort_spill.rs`) and must return exactly the in-memory stable sort on both pipelines; other operators still fail at the limit.
- Batch output (`app/batch_output.rs`) must write the bytes of the row writers, in batch order, and every batch returned before a stream error.
- `SELECT *` over JSONL files runs on the batch pipeline with late materialization (`star_scan.rs`): the scan keeps each row's line as `read_line` frames it and the record is decoded from it with the row reader's decoder. Its records, bytes, row order and errors must be the row reader's; a LIMIT without ORDER BY stays on the row reader.
- Validate benchmark answers before accepting timings. Preserve historical measurements with their original source/data/query identities; use a new result directory for a new run.

## Progress
Track in CHANGELOG.md
