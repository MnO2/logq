# Documentation

Start with the [README](../README.md) for installation, quick start, SQL reference, and CLI options.

## Guides

| Document | Contents |
| --- | --- |
| [architecture.md](architecture.md) | Parsing, planning, pipeline selection (row and batch), parallel morsel execution, LZ4 external spill, memory budget, data model, and output. |
| [functions.md](functions.md) | Complete reference of all 142 built-in scalar functions, 13 aggregate functions, and special SQL expressions. |
| [verification.md](verification.md) | The Lean 4 formal model: audited theorems, differential testing against the Rust engine, defects found, and verified invariants. |
| [benchmarks.md](benchmarks.md) | End-to-end benchmark methodology, Dec 2026 comparisons against DuckDB 2.0.1, and historical baselines. |

## Performance Reports

Dated, answer-checked measurements. Each preserves the source revision, corpus, and query identities it was measured with; newer reports do not overwrite older ones.

| Date | Report |
| --- | --- |
| 2026-04-05 | [Optimization log](performance/2026-04-05-optimization-log.md): microbenchmark-driven work on parsing, tokenizing, and execution |
| 2026-09-05 | [Implementation and measurements](performance/2026-09-05-results.md): parallel scans, thread scaling, memory ceilings |
| 2026-09-05 | [Expanded workloads](performance/2026-09-05-expansion.md): paired 100K/500K-row workloads and scanner experiments |
| 2026-09-05 | [Operator and file controls](performance/2026-09-05-next-milestones.md): predicate selectivity, gzip, and multi-file controls |
| 2026-09-06 | [Execution milestones](performance/2026-09-06-execution.md): nested pruning, batch output, arithmetic, plan reuse, external sorting |
| 2026-11-30 | [DuckDB comparison](performance/2026-11-30-duckdb-comparison.md): 15 queries against DuckDB 2.0.1 at 100 MB and 1 GB, profiles, and adoptions |
| 2026-11-30 | [High-cardinality GROUP BY](performance/2026-11-30-high-cardinality-groupby.md): stored hashes, flat group storage, and parallel partitioned merge |
| 2026-12-01 | [IN-list predicate](performance/2026-12-01-in-list-predicate.md): bitmap evaluation of `IN` over columns |
| 2026-12-04 | [Full ORDER BY, spill, windowed reads, and parallel output](performance/2026-12-04-full-sort-spill-output.md): parallel columnar sort, spill under `--max-memory`, windowed reads, and batch-native output |
| 2026-12-04 | [Typed projection kernels and fixed-format computed projections](performance/2026-12-04-typed-projection-kernels.md): column kernels for strings, `LIKE`, `CAST`, checked `Int64`, and `CASE` |
| 2026-12-05 | [`SELECT *` with late materialization](performance/2026-12-05-select-star-late-materialization.md): line-column `SELECT *` batch scanning and late decoding |
| 2026-12-05 | [Regex-format batch scan](performance/2026-12-05-regex-format-batch-scan.md): columnar parallel batch scan for `clf`, `combined`, and `--format-file` |
| 2026-12-05 | [Join build-side selection](performance/2026-12-05-join-build-side.md): left-side hash build with order-preserving bucketing (`BucketJoin`) |

## Specifications & Reference

| Document | Contents |
| --- | --- |
| [reference/numeric-migration.md](reference/numeric-migration.md) | Implemented (archived) `Int64`/`Float64` exact cross-type compatibility specification. |
| [reference/PartiQL-Specification.pdf](reference/PartiQL-Specification.pdf) | PartiQL specification (August 1, 2019 draft), semantic ground truth for the supported subset. |
| [../tests/conformance/README.md](../tests/conformance/README.md) | Executable PartiQL examples adapted from `partiql-tests`, with explicit skips. |

## Elsewhere in the Repository

| Document | Contents |
| --- | --- |
| [../lean/README.md](../lean/README.md) | Lean 4 project layout, build steps, and reference interpreter protocol. |
| [../scripts/bench_e2e/README.md](../scripts/bench_e2e/README.md) | Benchmark harness and answer-validation rules. |
| [../fuzz/README.md](../fuzz/README.md) | Parser fuzzing guide. |
| [../CONTRIBUTING.md](../CONTRIBUTING.md) | Repository layout, workflow, checks, and release process. |
| [../CHANGELOG.md](../CHANGELOG.md) | Detailed change log. |
