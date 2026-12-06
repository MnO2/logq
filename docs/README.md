# Documentation

Start with the [README](../README.md) for installation, the SQL reference and the CLI.

## Guides

| Document | Contents |
| --- | --- |
| [architecture.md](architecture.md) | Parsing, planning, pipeline selection (row and batch), parallel scans and aggregation, the memory budget, the data model and output. |
| [verification.md](verification.md) | The Lean 4 model: what is proved, the differential test that ties the Rust engine to it, the defects it found, and the remaining deviations. |
| [benchmarks.md](benchmarks.md) | End-to-end benchmark methodology, the historical comparison with DuckDB, ClickHouse local and angle-grinder, and the current measurements. |

## Performance reports

Dated, answer-checked measurements. Each keeps the source revision, data and query
identities it was measured with; a later report does not rewrite an earlier one.

| Date | Report |
| --- | --- |
| 2026-04-05 | [Optimization log](performance/2026-04-05-optimization-log.md): microbenchmark-driven work on parsing, tokenizing and execution |
| 2026-09-05 | [Implementation and measurements](performance/2026-09-05-results.md): parallel scans, thread scaling, memory ceilings |
| 2026-09-05 | [Expanded workloads](performance/2026-09-05-expansion.md): paired 100K/500K-row workloads and scanner experiments |
| 2026-09-05 | [Operator and file controls](performance/2026-09-05-next-milestones.md): predicate selectivity, gzip and multi-file controls |
| 2026-09-06 | [Execution milestones](performance/2026-09-06-execution.md): nested pruning, batch output, arithmetic, plan reuse, external sorting |
| 2026-11-30 | [DuckDB comparison](performance/2026-11-30-duckdb-comparison.md): 15 queries against DuckDB 2.0.1 at 100 MB and 1 GB, profiles of both engines, and what to adopt |
| 2026-11-30 | [High-cardinality GROUP BY](performance/2026-11-30-high-cardinality-groupby.md): stored hashes, flat group storage and a parallel partitioned merge, measured step by step |
| 2026-12-01 | [IN-list predicate](performance/2026-12-01-in-list-predicate.md): IN over a column evaluated as bitmap columns instead of a per-row loop — profile, fix and paired measurements |
| 2026-12-04 | [Full ORDER BY, spill, windowed reads and parallel output](performance/2026-12-04-full-sort-spill-output.md): a columnar parallel sort that spills under `--max-memory`, scans without a mapping, and batch-native CSV/NDJSON — a proposal's claims checked, the changes, and measurements against the previous binary and DuckDB |
| 2026-12-04 | [Typed projection kernels and fixed-format computed projections](performance/2026-12-04-typed-projection-kernels.md): column kernels for string functions, `LIKE`, `CAST`, checked `Int64` arithmetic and `CASE`, and computed projections over ELB/ALB/S3/Squid on the batch pipeline — a roadmap's claims checked, the changes, a defect found in the previous binary, and measurements against it and DuckDB |
| 2026-12-05 | [`SELECT *` with late materialization](performance/2026-12-05-select-star-late-materialization.md): `SELECT *` over JSONL filtered, sorted and limited in batches of lines, records decoded only for returned rows — with a second review's table of remaining gaps re-measured |
| 2026-12-05 | [A batch scan for `clf`, `combined` and custom regex formats](performance/2026-12-05-regex-format-batch-scan.md): files of the regex formats scanned in batches and in parallel, columns only for the captures a query reads, a tokenizer for the built-in formats — the profile, what the row reader does with a line, and paired measurements at 100 MB and 1 GB |
| 2026-12-05 | [The build side of an INNER join](performance/2026-12-05-join-build-side.md): the hash table built on the smaller input, with the left input's order restored by bucketing instead of swapping the inputs — where a join's order shows, the design, its proofs, memory under `--max-memory`, and measurements of both spellings against the previous binary and DuckDB |

## Proposals

| Document | Status |
| --- | --- |
| [proposals/numeric-migration.md](proposals/numeric-migration.md) | Proposed Int64/Float64 compatibility contract; not the current runtime. |

## Reference

| Document | Contents |
| --- | --- |
| [reference/PartiQL-Specification.pdf](reference/PartiQL-Specification.pdf) | The PartiQL specification (draft of August 1, 2019), the semantic ground truth for the supported subset. |
| [../tests/conformance/README.md](../tests/conformance/README.md) | Executable PartiQL examples adapted from `partiql-tests`, and the explicitly skipped areas. |

## Elsewhere in the repository

| Document | Contents |
| --- | --- |
| [../lean/README.md](../lean/README.md) | The Lean project: files, build, and the input format of the reference interpreter. |
| [../scripts/bench_e2e/README.md](../scripts/bench_e2e/README.md) | The benchmark harness and its validation rules. |
| [../fuzz/README.md](../fuzz/README.md) | Parser fuzzing. |
| [../CONTRIBUTING.md](../CONTRIBUTING.md) | Repository layout, development workflow, checks and releases. |
| [../CHANGELOG.md](../CHANGELOG.md) | Changes by release. |
| [plans/README.md](plans/README.md) | Design history: proposals, reviews and implementation plans, by topic. |
