# logq — PartiQL Query Engine for Server Logs

## Project Overview
logq is a Rust CLI tool implementing a PartiQL subset for JSONL, CSV, TSV, ELB, ALB, S3, Squid, CLF, combined, and custom regex logs. It supports gzip and zstd compression, sharded tables, morsel-driven multi-core batch execution, and universal LZ4-compressed external spilling under `--max-memory`. Rust 1.85 is the MSRV.

## Architecture
- **App / CLI** (`src/main.rs`, `src/app/`): CLI commands (`query`, `explain`, `schema`), parse → plan → execute orchestration (`mod.rs`), diagnostics (`diagnostics.rs`), JSON/CSV writers (`output.rs`), aligned ASCII table writer with spill (`table_output.rs`), batch-native parallel output (`batch_output.rs`)
- **Parser** (`src/syntax/`): nom-based parser producing AST nodes and desugaring (`BETWEEN`, `COALESCE`, `NULLIF`)
- **Logical Planner & Optimizer** (`src/logical/`): AST → logical plan tree, name binding (`binding/`: `Projection`, `GroupedSelect`), verified optimizer passes (`optimizer.rs`), physical plan conversion
- **Physical Executor** (`src/execution/`): Pull execution through `RecordStream` and typed `BatchStream` operators, unified morsel-parallel pipeline (`pipeline/`, with its waiting and shutdown rules in `progress.rs`), columnar formats (`json_batch_scan.rs`, `csv_batch_scan.rs`, `regex_batch_scan.rs`, `batch_scan.rs`), modular `batch_groupby/` & `batch_hash_join/`, and LZ4 external spill (`spill/`, `sort_spill.rs`)
- **Common Types** (`src/common/`): `Value` enum, path evaluation, data sources
- **Functions** (`src/functions/`): Scalar registry and bound function handles
- **Typed Kernels** (`src/simd/`): Bitmaps, selection vectors, padded columns, numeric kernels
- **Lean Model** (`lean/`): 371 audited Lean 4 theorems and the differential-test reference interpreter (`logq-model`)

See `docs/architecture.md` for pipeline selection, source ownership, numeric representation, and memory/spill behavior.

## Rules
- Run `cargo test` before every commit
- Never commit code that breaks existing passing tests
- Write tests BEFORE implementation (test-first)
- Commit after every meaningful unit of work
- Update `CHANGELOG.md` (and `docs/architecture.md` / `docs/verification.md` when applicable) after completing each milestone

## Out of Scope
PIVOT, Ion literals, bag literals (`<<>>`), correlated subqueries, window functions, schema-based type checking.

## Verification

Core CI surface:
- `cargo fmt --all -- --check`
- `cargo clippy --all-targets -- -D warnings` (and `--all-features`)
- `cargo test --all-features`
- `python3 -m unittest discover -s scripts/bench_e2e -p 'test_*.py'` (when benchmark scripts change)
- `python3 scripts/architecture_harness.py` (109 architecture contracts, about 40 s; `--suite binding|progress|alignment|optimizer|positions|faults`, `--repeat 5` for thread schedules)
- `./scripts/verify.sh` (`lake build` + `cargo test --all-features` with `LOGQ_REQUIRE_LEAN_MODEL=1`)
- `python3 scripts/fault_boundary_fuzz.py --runner target/debug/examples/fault_probe --seed 42 --cases 100` (when spilling, reservations or parallel scans change; the runner is built by `cargo test --all-features`)
- `python3 scripts/duckdb_diff_fuzz.py --queries 1500 --seed 42` (DuckDB SQL oracle + 5-pipeline differential fuzzing, when `duckdb` CLI is installed)

Feature-gated probes and Criterion benchmarks require `--features bench-internals`.
When changing semantics covered by `lean/` (see `docs/verification.md`), update the Lean model, prove equivalence with standard axioms only, add an audit check in `lean/Logq/Audit.lean`, and add regression coverage in `tests/verified_semantics.rs`.

## Architecture Invariants

- A name is looked up once, as the query writes it, and becomes an identity (`ProjectionId`, `KeyId`). Never rewrite a name and look it up again, and never derive a block's output columns outside `logical/binding/`. `Bound` expressions are lowered as they are.
- Where a clause looks a name up is a row in `Clause::tiers` (`binding/grouping.rs`), not a condition in the clause's code.
- A column that the planner adds gets its name from `PrivateNames`, or is out of band (`Record::hidden`) beside rows whose fields are unknown. It never reaches a result.
- An operation carries the `Position` where the query writes it (`src/common/position.rs`), and its error takes it along (`ExpressionError::at`, `AggregateDef::failed`). Hand it on when a plan is rebuilt; `Position::UNKNOWN` is for operations that the query does not write. Diagnostics never search the query's text for a runtime error.
- What an item in flight does without room in the budget is `Turn::when_refused` (`pipeline/progress.rs`). At most one batch and one chunk that a scan hands on are outside the budget, and one batch for each top-N worker, which reads its own.
- Every wait of a parallel scan is in the table at the top of `progress.rs`, with the event that ends it. No wait has a timeout, and none is for a pipe's writer. Extend the model in `progress_tests.rs` with a new wait.
- The consumer of a parallel scan never waits for the window, which only it moves: waiting claims are methods of `progress::Worker`, and the thread that starts workers has `claim_first` only.
- Every temporary file and every charge of a query goes through its `MemoryTracker` (`SpillFile::create(&memory)`), which carries the probe that tests watch and let fail (`src/execution/probe/`). A default build has no switch for faults; never add a global, a thread-local or an environment variable for one.
- A new architecture-level regression test belongs in a suite of `scripts/architecture_harness.py`.

## Execution Invariants

- Preserve `NULL`/`MISSING`, field presence, numeric types, and output ordering across row, batch, parallel, and spilled pipelines at every thread setting.
- Runtime numbers are signed `Int64` and IEEE 754 binary64 `Float64`. Cross-type equality, hashing, grouping, joins, and ordering are unified without rounding `i64` through `f64` (`Int64(n) == Float64(x)` iff `x` is exact integral equal to `n`, and `Int64(0) == Float64(0.0) == Float64(-0.0)`). Integer-only `SUM` uses checked `i128` accumulation with checked `Int64` finalization; mixed/float `SUM`, `AVG`, and `AVG(DISTINCT)` use exact order-independent Kulisch binary64 summation (`ExactFloatSum`) returning `Float64`. Parsers reject integers outside `i64::MIN..=i64::MAX` and non-finite floats (including in pruned/ignored fields) with exact binary64 round-trip parsing.
- Required-field pruning reduces retained values while still validating ignored JSON/CSV/regex fields in consumed lines.
- `LIMIT` and `OFFSET` must remain demand-driven where later input or expression errors would otherwise become observable.
- Input files must not change during a query. Plain files are read through per-worker windows (`FileRangeReader`), never memory-mapped. Parallel queues and cancellation must remain bounded and must not hide earlier errors.
- `--max-memory` estimates retained execution state (not process RSS or output buffers) through one shared query tracker. At budgets `>= 128 KiB` (recommended `>= 256 KiB` for mixed-type JSON inputs), `ORDER BY` / Top-N (batch and row), `GROUP BY` (including single-group unbounded aggregates, `approx_count_distinct`, and `approx_percentile`), `DISTINCT` (batch and row), `HashJoin` (batch and row), and `INTERSECT`/`EXCEPT` spill to LZ4-compressed anonymous temporary files and must match in-memory results and error ordering identically.
- Batch output (`src/app/batch_output.rs`) must write the exact bytes of the row writers, in batch order, including every batch returned before a stream error.
- `SELECT *` over JSONL files runs on the batch pipeline with late materialization (`star_scan.rs`); a `LIMIT` without `ORDER BY` stays on the row reader so later lines remain unread.
- Keep `size_of::<AccumulatorState>() <= 40`.
- Validate benchmark answers before accepting timings. Preserve historical measurements with their original source/data/query identities; use a new result directory for a new run.

## Progress
Track in `CHANGELOG.md`.
