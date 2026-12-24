# logq Architecture

logq parses PartiQL into a logical plan, converts that plan to executable nodes,
and pulls results through row or columnar batch operators. Both paths share the
runtime value model, function registry, and query memory tracker.

```text
SQL → syntax/parser.rs → syntax/desugar.rs → logical/parser/
                                                    ↓
                                             logical/types.rs
                                                    ↓
                                             execution/types/
                                               ↙          ↘
                                       RecordStream    BatchStream
                                               ↖          ↙
                                           output in app/
```

## Source Layout

| Location | Responsibility |
| --- | --- |
| `src/main.rs` | clap commands, table specifications, thread and memory options |
| `src/app/` | Parse/plan orchestration (`mod.rs`), syntax/planning/runtime diagnostics (`diagnostics.rs`), JSON/CSV result writers (`output.rs`), aligned ASCII table writer (`table_output.rs`), batch-native parallel output (`batch_output.rs`), lifecycle probe (`lifecycle_probe.rs`), queries with single optimizer rules turned off (`optimizer_probe.rs`), queries with one event that fails (`fault_probe.rs`) |
| `src/common/types.rs` | Runtime `Value`, paths, variables, data sources |
| `src/syntax/` | AST, nom parser, desugaring |
| `src/logical/` | Logical plan construction (`parser/{mod,binder,error,expr,from,group_by,post_select,select_names,setop,status_code}.rs`), name binding (`binding/{mod,projection,grouping}.rs`), expression equivalence & table scoping (`expr_match.rs`), the input rows of a grouping (`aggregate_input.rs`), verified optimizer passes (`optimizer.rs`) and the set of them that a query runs (`pushdowns.rs`), and physical conversion |
| `src/execution/types/` | Physical nodes (`node.rs`), pipeline selection (`pipeline_choice.rs`), batch and row stream builders (`batch_paths.rs`, `batch_build.rs`, `row_build.rs`), multi-read `stdin` temp-file spooling (`stdin_spool.rs`), expressions (`expression.rs`), errors (`error.rs`), aggregates and their state (`aggregate.rs`, `accumulator/{mod,extremum,distinct,distinct_num,exact_sum,hll,tdigest}.rs`) |
| `src/execution/stream/` | Row records and pull operators (`mod.rs`, `scan.rs`, `group_by.rs`, `join.rs`, `setop.rs`) |
| `src/execution/batch*.rs`, `batch_groupby/`, `batch_hash_join/`, `setop_schema.rs` | Typed batches, scans, predicates, projection, grouping (`mod.rs`, `key_store.rs`, `state.rs`, `merge.rs`, `top_n.rs`, `distinct_counts.rs`, `column_builder.rs`, `spill.rs`, `ungrouped_spill.rs`, `probe.rs`), sorting, limits, hash joins (`table.rs`, `index.rs`, `probe.rs`, `left_build.rs`, `grace_spill.rs`), set operations (`batch_setop.rs`), and shared generic `UniformProbe` row/batch/spill set-op schema alignment with a 2 MiB default spill cap (`setop_schema.rs`) |
| `src/execution/group_key.rs` | The key encoding of GROUP BY, DISTINCT, hash joins and set operations: equal encodings exactly when the values are equal |
| `src/execution/batch_expression.rs`, `batch_kernels/` | Bound scalar expressions for batch projections; typed column kernels (`mod.rs`, `case.rs`, `arithmetic.rs`, `cast.rs`, `string.rs`, `datetime.rs`) with the error frontier |
| `src/execution/pipeline/` | Unified morsel-driven parallel pipeline (`source.rs`, `chunked.rs`, `operators.rs`; what a scan may do next in `progress.rs`; morsels for workers and the end of their threads in `feed.rs`; `streaming_sink.rs`, `aggregate_sink.rs`, `top_n_sink.rs`, `cardinality_tail.rs`, `planner.rs`) |
| `src/execution/json_tokenizer.rs`, `json_reader.rs`, `json_column_builder.rs`, `json_batch_scan.rs` | SIMD (`aarch64` NEON / `x86_64` SSE2) JSON scanning, predicted raw-key matching, zero-multiply number skipping, full validation, selective retention, direct column construction |
| `src/execution/csv_batch_scan.rs` | Shared RFC 4180 CSV/TSV parser, dynamic cell typer, row reader, and columnar batch scanner with column pruning |
| `src/execution/datasource/`, `regex_format.rs` | Readers, gzip/zstd compression detection, fixed-format schemas/timestamp parsers, built-in and custom formats; the line matcher shared with the regex-format batch scan (pattern, `clf`/`combined` tokenizer, access-log timestamp) |
| `src/execution/regex_batch_scan.rs` | Batch scan of `clf`, `combined` and `--format-file` tables with adaptive `DictUtf8` encoding and `RegexPrefilter` `WHERE` pushdown: one match per line, typed columns for the captures a query reads |
| `src/execution/field_analysis.rs` | Required-field analysis, JSON/CSV/TSV projection, and per-alias scoped join projections |
| `src/execution/parallel.rs` | Parallel-input eligibility, parallel framing `COUNT(*)` |
| `src/execution/memory.rs` | Shared retained-state estimates and reservations |
| `src/execution/probe/` | What a query does with files, memory, threads and waits, noted for tests, and the one event that a test has fail (`on.rs`); empty types in a normal build (`off.rs`) |
| `src/execution/prefix_sort.rs` | Sort-key encoding and the row-wise bounded top-N heap (nested-path sort keys, the row pipeline) |
| `src/execution/columnar_top_n.rs` | `ColumnTopN`: bounded top-N over column batches, typed keys compared in place, rows positioned by `(chunk, row)` |
| `src/execution/spill/`, `columnar_sort.rs`, `sort_spill.rs`, `ordered_parallel.rs` | Zero-dependency LZ4-compressed external spill layer (`spill/{mod,io,codec,partition}.rs` with framed `SpillSegment`, per-pass disk reclamation, `TypedColumnBuilder` drains, and shared skew-safe repartitioning); columnar full sort over normalized key entries; spilled runs, their codec and k-way merge; ordered parallel production |
| `src/app/batch_output.rs` | Batch-native NDJSON/JSON/CSV formatting, parallel for large results |
| `src/execution/star_scan.rs` | `SELECT *` over JSONL files: zero-DOM `canonical_json_bytes` fast path for clean lines, falling back to full record decode for non-canonical lines |
| `src/execution/semi_join.rs` | Immutable `SemiJoinSet` (`DenseInt64` bitset / `Int64` / `Str` / `Generic`) and `LIMIT 1` `EXISTS` evaluation for batch/parallel semi-join and anti-join predicates |
| `src/functions/` | Registered scalar functions and shared function handles |
| `src/simd/` | Typed kernels, bitmaps, selection vectors, padded storage |

## Pipeline Stages

### 1. Parsing (`syntax/parser.rs`)

The nom parser turns the query into `ast::Query`: a `With { ctes, body }` wrapper for
non-recursive CTEs, a boxed `SelectStatement`, or a `SetOp` with left/right queries.
SELECT statements contain projection (including compound aggregate expressions such as
`round(avg(x), 2)`), FROM, and optional filtering, grouping (including arbitrary expressions,
SELECT aliases, and 1-based ordinals, with or without aggregates), HAVING, ordering (defaulting
to `ASC`, with `NULLS FIRST` / `NULLS LAST`, arbitrary expressions, and 1-based ordinals), LIMIT,
and OFFSET clauses. Keywords are case-insensitive. Expressions include nested paths, bracketed
string attribute access (`t['@timestamp']`, `headers['x-forwarded-for']`), array
indices, literals, unary `-`/`+`, arithmetic (`+`, `-`, `*`, `/`, `%`), comparisons (`!=` and
`<>`), `LIKE`/`ILIKE`, boolean operators, casts, function calls, `COUNT/SUM/AVG(DISTINCT expr)`,
searched and simple `CASE` (`CASE expr WHEN ...`), full-`Query` scalar subqueries (`WITH`/`UNION`/`ORDER BY`/`LIMIT`), `[NOT] IN (SELECT ...)`, `[NOT] EXISTS (SELECT ...)`, and `JOIN ... USING (...)`. Multiline SQL,
`--` / `/* ... */` comments, and optional trailing `;` are supported; the application rejects
unconsumed query text.

In `FROM`, a `JOIN` binds tighter than a comma: `a, b JOIN c ON p` is `FromClause::Comma` of `a` and
the join. `CROSS JOIN` binds like the other joins, from left to right.

The AST types in `syntax/ast.rs` are the source of truth for supported syntax;
`tests/conformance/` records selected PartiQL examples and explicit exclusions.

### 2. Desugaring (`syntax/desugar.rs`)

This recursive pass rewrites syntactic sugar before planning when operands are safe to duplicate
(compound expressions in `BETWEEN` / `COALESCE` keep native single-evaluation nodes so fallible,
expensive, or non-deterministic operands are never evaluated twice):

| Input | Core behavior |
| --- | --- |
| `x BETWEEN a AND b` | `x >= a AND x <= b` for leaf `x` (native single-eval `Between` for compound `x`) |
| `x NOT BETWEEN a AND b` | `x < a OR x > b` for leaf `x` (native single-eval `NotBetween` for compound `x`) |
| `COALESCE(a, b, ...)` | Native single-eval `Coalesce` skipping both NULL and MISSING (vectorized kernel in batch mode) |
| `NULLIF(a, b)` | Native single-eval `NullIf` returning NULL when `a = b`, else `a` (zero-copy bitmap kernel in batch mode) |
| `CASE x WHEN v THEN r ...` | Lowered to searched `CASE WHEN x = v THEN r ...` |

Rewrites also traverse nested expressions and subqueries. Changes here must
preserve three-valued logic and branch evaluation behavior.

### 3. Logical Planning (`logical/parser/`)

Planning resolves table references against `DataSourceRegistry`, separates
aggregate inputs from scalar projection, and builds an operator tree. Filters
implement WHERE and HAVING at their respective stages. Projection, grouping,
deduplication, ordering, and limits are placed according to query semantics;
they are not interchangeable passes.

Before any clause is planned, `select_names.rs` gives every SELECT item without a name the
name `_N`, its position in the list counted from 1. GROUP BY, HAVING, ORDER BY, and both
pipelines therefore see one name per item, whichever operator computes it. Nodes built without
names (aggregate inputs, library plans) fall back to the same numbering
(`common::unnamed_column`).

Plans include `DataSource`, `Filter`, `Map`, `GroupBy`, `Distinct`, `OrderBy`,
`Offset`, `Limit`, `Alias` (for scoped/aliased CTEs), cross/outer/hash joins, and
set operations. Equality join keys can use a hash join with an optional residual
predicate; other joins use nested loops, which test a pair of rows before they merge it
(`PairFilter` in `stream/join.rs`). Non-recursive `WITH` CTEs are resolved
sequentially into a CTE scope map: an unaliased single-table CTE reference inlines
its logical subtree directly (preserving morsel-parallel batch execution), while
aliased or joined CTEs wrap their subtree in `Node::Alias` (backed by
`ScopedBatchStream` on the batch pipeline and `ProjectionStream` on rows).
Non-correlated subqueries (`IN (SELECT ...)`, `NOT IN (SELECT ...)`, `EXISTS`,
scalar subqueries) are planned recursively with both the source registry and any
visible CTE bindings.

The status codes of ELB and ALB logs are text (`LogSchema::status_codes`), and text is never equal to
a number. `parser/status_code.rs` lowers a comparison of one with a number that the query writes to
expressions that exist already: `c = 200` to `NULLIF(c, '-') IN (200, '200')`, and `c >= 500` to
`CAST(NULLIF(c, '-') AS FLOAT) >= 500`. The executor and its comparison rules know nothing of it.
Each form can fail where the written one could, and is right for numbers in the column too, so
`StatusColumns` may hold a column that has status codes in some rows only. `PlanCtx::status_codes`
holds those of the rows that an expression is lowered on: FROM builds it, a grouping and a SELECT
list pass it on along the columns of `binding/`, and a CTE, a derived table and a set operation hand
it to the query around them by name.

The logical layer distinguishes value-producing `Expression` from boolean
`Formula`. Physical conversion in `logical/types.rs` builds execution nodes and
keeps literals as constant values, so JSON fields cannot shadow SQL constants.
Before stream creation (after `LIMIT 0` short-circuiting), `Node::materialize_subqueries`
builds each `[NOT] IN (SELECT ...)` once into an immutable `Arc<SemiJoinSet>`
(`src/execution/semi_join.rs`, specialized to `DenseInt64` bitsets for small integer
spans, `HashSet<i64>`, `HashSet<Box<str>>`, or unified `HashSet<Value>` with
`has_absent` / `is_empty` tracking) and evaluates each `EXISTS (SELECT ...)` via
`LIMIT 1` into `Formula::Constant(bool)`, and each scalar subquery (`(SELECT ...)` used as a
value) into `Expression::Constant` (`SemiJoinSet::eval_scalar`: NULL without a row, an error for
a second row or for a row of several fields; only two rows are read), keeping `BatchFilterOperator`,
`BatchExpressionOperator`, and parallel morsel workers lock-free and vectorized. Subqueries are
not correlated: each runs with the query's variables, never an outer row's, so an unqualified
column inside one names its own table's column. The planner rejects a scalar subquery whose
SELECT list has several expressions. When a query scans standard input more than once
(set operations, repeated CTEs, self-joins, or subqueries over the same `stdin` table),
`execution/types/stdin_spool.rs` automatically spools `stdin` once to an anonymous temporary
file in `TMPDIR` (preserving raw gzip/zstd bytes for transparent decompression on every read,
bypassing spooling under `LIMIT 0` or single-read queries, and cleaning up on drop).
Comma-join chains of 2 or more tables extract equi-join predicates directly into left-deep
`HashJoin` trees across all aliases accumulated on the left side.

#### Binding names to columns (`logical/binding/`)

A name does not identify a column: `SELECT id AS x, count(*) AS id FROM t GROUP BY id HAVING id >= 3
ORDER BY id` has a key and a count called `id`, HAVING means the key, and ORDER BY the count. So
every name is looked up once, as the query writes it, and becomes an identity. A `ProjectionId` is a
position in the SELECT list, a `KeyId` a position in GROUP BY. Later steps read `Bound` expressions,
whose columns are physical columns of the rows that they are evaluated on, and never look one up.

A block has up to three kinds of rows. *Input* rows are what FROM and WHERE leave. *Group* rows hold
the keys and what the grouping computes. *Projected* rows hold the SELECT list. The steps of a block
(`parse_query_with_ctes_aligned`) are:

1. `select_names.rs` names the items, and `GroupedSelect::bind_select` binds GROUP BY and SELECT.
   A block without a grouping has a `SelectList` instead: a `Projection` if every column is known, or
   a `StarList` that says which written items no star can replace.
2. Below a set operation, `setop::keep_positions` gives columns that share a name slots of their own.
3. `GroupedSelect::bind_clauses` binds HAVING, DISTINCT and ORDER BY.
4. The clauses are lowered in SQL's order. A grouped block is always planned as input projection,
   `GroupBy`, HAVING and projection. The last one is left out if the group rows are the SELECT list
   already (`GroupedBlock::is_grouping_itself`), so `SELECT k, count(*) ... GROUP BY k` has no extra step.
5. `parser/post_select.rs` places DISTINCT, ORDER BY, OFFSET and LIMIT, and drops hidden columns.

| Decision | Owner |
| --- | --- |
| which column a name or `ORDER BY 2` means, which columns the rows still hold when names repeat, where the projected rows hold an input path | `Projection` (`named`, `at`, `is_held`, `read`) |
| what a GROUP BY key is, what a group computes, under which column each is | `GroupedSelect` (`resolve_keys`, `compute`) |
| whether `GROUP BY u` means an item or a column of the input | `item_of_alias` (`binding/grouping.rs`): the items called `u` and a fixed schema decide, no other clause |
| where SELECT, HAVING and ORDER BY look a name up above a grouping, and in which order | `Clause::tiers`, one table |
| input row or projected row for ORDER BY without a grouping | `SortSource::of` (`parser/binder.rs`) |
| names that no query can write | `PrivateNames`; columns beside rows whose fields are unknown are out of band (`Record::hidden`) |
| whether two expressions are the same | `expr_match::same_expression`, `expr_is_deterministic` |
| positions across set operations | `OutputLayout` (`parser/setop.rs`), built from the `Projection` |

The clauses differ on purpose, and the table in `Clause::tiers` is where they do:

- A name that the query writes (`GROUP BY ... AS`, `GROUP AS`) comes before one that is only implied.
- HAVING and expressions in ORDER BY find a GROUP BY key first: an expression that GROUP BY names, a
  path into one, or the name that `GROUP BY ... AS` gives it. An output column comes after that, and
  last the attribute that one key's path ends in (`p` for `GROUP BY o.p`). A name that is a whole sort
  key is the output column first, as in DuckDB and PostgreSQL.
- An aggregate is computed once, however often and in whichever clause it is written, unless it is
  volatile. HAVING-only aggregates need an explicit GROUP BY if SELECT has none.
- What ORDER BY reads and SELECT does not return (another key, another aggregate, the column at a
  position whose name a later one takes) is carried beside the SELECT list and dropped at the end.
- Under DISTINCT only the returned rows are left, and one stands for many groups. A sort key has to be
  returned (`OrderByNotInDistinct`, `OrderByKeyNotInDistinct`). If the SELECT list returns every key,
  its rows are distinct already: DISTINCT is dropped (`dedup_groups_of_returned_keys`) and ORDER BY can
  use whatever a group has.
- Without a grouping, ORDER BY looks a whole key up in the SELECT list first, and the columns of an
  expression in the input first. On a format without a schema only the row knows its fields, so such
  a column is `CASE WHEN <input> IS NOT MISSING THEN <input> ELSE <output> END`. A key that no output
  column holds is a hidden column (`runQuery_orderInput`), and the `Map` that drops it stands above
  `Limit`, so `LIMIT` over `ORDER BY` stays one top-N operator.

A column omits its table only if FROM binds a single simple table (`TableScope::bare_table`): in a join,
`t.id`, `u.id` and `id` are three expressions. The rows that `GROUP AS` collects are the input's: keys
and aggregate arguments beside them are hidden columns, never fields.

Names of strings still decide in three places, because nothing better is known there: fields of rows
without a schema, the slots by which executors address columns, and the names of a derived table, which
the query around it can only read by name.

**To add a clause that reads names**, give it a row in `Clause::tiers` and bind it in
`GroupedSelect::bind_clauses`; without a grouping, bind it in `SortBinder`. **To add a kind of SELECT
item**, build its `ProjectedColumn` in `SelectList::of_scan` and `GroupedSelect::bind_select`. Both
need no change in other clauses, in set operations or in the executor.

`logical/optimizer.rs` runs semantics-preserving logical passes (`optimize_plan`)
after logical planning. Passes 2 to 4 go through `Pushdowns` (`logical/pushdowns.rs`), which a query
hands down to its subqueries and branches. Every query of the program has `Pushdowns::ALL_ON`; tests
and `examples/optimizer_rules.rs` turn single passes off for one query and read what each of them did
(`scripts/optimizer_error_fuzz.py`, see [`verification.md`](verification.md)).
1. **Redundant star-projection elimination** (`eliminate_redundant_star_maps`): strips
   inner `Map([Named::Star], child)` wrappers beneath outer projections (such as
   `WITH c AS (SELECT * FROM it WHERE ...) SELECT col FROM c`) so column pruning and
   parallel batch execution apply across CTE boundaries.
2. **Verified `UNION ALL` `LIMIT` pushdown** (`push_limit_into_union_all`): pushes `LIMIT k`
   and `LIMIT k OFFSET m` (`bound = m + k`) through 1-to-1 `Map`/`Alias` wrappers into
   `UNION ALL` branches (enabling bounded Top-N heaps inside branches and tightening
   existing branch limits), while refusing `UNION` distinct (`Distinct`), `Filter`,
   `OrderBy`, `GroupBy`, `LIMIT 0`, and any `SetOpAlignment::DynamicPositional { right_uniform: false, .. }`
   right branch (whose full-stream schema homogeneity must be observed before deciding positional
   renaming) (`SetOp.unionAll_take_pushdown`, `SetOp.unionAll_offset_limit_pushdown`, and
   `SetOp.union_distinct_take_pushdown_unsound`).
3. **Verified `HAVING` group-key pushdown** (`push_having_below_groupby`): pushes error-free
   `HAVING` group-key conjuncts below `GroupBy` (and below error-free `Map`s, rewriting key
   output names to source paths so downstream join pushdown composes automatically) when
   grouping has explicit non-empty keys, every `HAVING` conjunct is error-free (including
   comparisons of `COUNT(*)` / `COUNT(expr)` against numeric constants such as
   `HAVING k = 'prod' AND count(*) > 10`, proved total by `finalize_count_isInt` and
   `compareRel_int_numeric_ok`), and every aggregate is total (`COUNT(*)`, `COUNT`, `MIN`,
   `MAX`, `FIRST`, `LAST`, `COUNT(DISTINCT)`), refusing ungrouped `HAVING`, fallible aggregates
   such as `SUM`/`AVG`, and predicates distinguishing `MISSING` from `NULL` (`IS [NOT] MISSING`,
   since `GROUP BY` coerces `MISSING` group keys to `NULL` before `HAVING`)
   (`groupAcc_filter_keyPred`, `finalize_count_isInt`, `compareRel_int_numeric_ok`,
   `having_pushdown_ungrouped_unsound`, `having_pushdown_sum_error_unsound`, and
   `having_pushdown_isMissing_unsound`).
4. **Error-free join predicate & pure-prefix semi-filter pushdown** (`push_filters_below_joins`):
   pushes single-side conjuncts below `INNER` joins (left or right) and `LEFT` joins (left side
   only) when every conjunct and any join residual predicate is statically error-free
   (`is_error_free_formula`, justified by `eval_and_swap_of_errorFree`,
   `join_push_left_filter_pure`, `join_push_left_filter_left_pure`,
   `join_push_right_filter_pure`, and `join_push_right_filter_left_unsound` in `lean/`).
   Columns, constants and `NULLIF` of them cannot fail; `NULLIF` compares like `=`.
   When later conjuncts or the join residual may fail, any leading two-valued error-free
   prefix conjunct (`eval_and_short_circuit_of_false`, `eval_and_split_of_twoValued`) is still
   pushed as a semi-filter below `INNER` / `LEFT` joins (`join_push_left_semifilter_fallible`,
   `join_push_right_semifilter_fallible`) while keeping error-raising conjuncts in written order
   above the join. Neither side is pushed below `FULL OUTER JOIN`
   (`join_push_left_filter_full_unsound`, `join_push_right_filter_full_unsound`).
   A `CrossJoin` is an inner join without keys here (`joinSpec_no_keys`, `cross_push_filters`,
   `cross_push_semifilters`): it compares every pair of rows, so it gains the most.
5. **GroupBy projection deduplication** (`dedup_groupby_map_projections`): collapses
   identical variable entries in a `GroupBy`'s child `Map` (e.g. `AVG(x), MIN(x), MAX(x)`)
   so each referenced column is materialized once.

### 4. Pipeline Selection (`execution/types/` & `execution/pipeline/planner.rs`)

`Node::get_with_memory_limit` creates one query-wide memory tracker, resolves
`--threads 0`, determines required source fields and per-alias `ScopedProjections`
(for joins), and constructs the execution tree. Eligible subtrees use columnar
operators. Unsupported parents can still consume a batch child through
`BatchToRowAdapter`.

Fixed-format sources (`elb`, `alb`, `s3`, `squid`) share one table of fields for each format
(`datasource/schema_fields.rs`: name, type, and whether quotes or brackets stand around the
field), one SIMD tokenizer (`batch_tokenizer::tokenize_line_into`), blank-line skipping, and
column pruning across both the row reader and `BatchScanOperator` (files and `stdin` alike).
The tokenizer returns the fields without their delimiters. AWS does not escape quotes that a
client sent, so it checks that the line reads as the table says to its end. If the next quote
does not lead there, `split_around_inner_quotes` compares all ways to close the quoted fields,
in one pass from the last field to the first, and takes the one with the fewest quotes left
inside. Two-phase filter pushdown parses pushed-down `WHERE` fields first
and materializes projected fields only for passing rows, ending the scan with `Reader Error`
after earlier valid rows on any unparseable read token. Computed projections over fixed formats
run directly in the batch pipeline. JSONL batching requires a known set of required root fields,
which can be empty for `count(*)`. Required object paths prune unreferenced nested siblings
while preserving full consumed-line validation, and static nested `AttrName` leaf paths extract
directly into typed scalar columns (`CompiledTarget::Nested`). Whole-object references override
narrower masks; array/index/wildcard and scoped shapes retain their safe full-value fallback.

Files of the regex formats — `clf`, `combined` and `--format-file` definitions — have a
batch scan of their own (`regex_batch_scan.rs`). It matches each line once and builds typed
columns (strings, `Int64`, `Float64`, and timestamps as values that keep their UTC offset)
only for the captures the query reads, or for all of them in the pattern's order when the
query reads whole records (`SELECT *` above a filter). Everything else is the row reader's
(`Reader::read_record`): a line is what `read_line` frames and is trimmed before it is
matched; a group that took no part in the match and `-` in a typed capture are NULL; and a
line the pattern does not match, or a typed capture that does not convert, ends the scan
with `Reader Error` at its row, after the rows before it. That holds for a capture the query
does not read too, so an unread typed capture is still checked — only its value is not
built. Lines of the built-in formats are split by a tokenizer (`tokenize_access_log`) where
ASCII alone decides the pattern's one match, and by the pattern otherwise; their timestamp
is decided without `chrono`'s format interpreter in the spelling servers write and by
`chrono` in every other. Differential tests pin the tokenizer to the pattern, the timestamp
path to `chrono`, and every projection of the scan to the row reader. Projected string columns
use adaptive `DictUtf8` dictionary encoding (automatically disabling per column after the first
high-cardinality batch `>= 256` rows). Single-column `WHERE` predicates (`RegexPrefilter`:
integer, float, `DateTime`, and string comparisons, `LIKE`/`NOT LIKE`/`ILIKE`/`NOT ILIKE`,
`IN`/`NOT IN`, and `IS [NOT] NULL`) push into `RegexBatchScanOperator` across sequential,
`FileRegex`, `RegexFiles`, and `ChunkedStream::Regex` scans, validating every consumed line and
typed capture while skipping column materialization for rejected rows.

Equi-joins (`Node::HashJoin` for `INNER`, `LEFT`, `RIGHT`, and `FULL OUTER`) execute in the batch
pipeline via `BatchHashJoinOperator` (`src/execution/batch_hash_join/probe.rs`) whenever
the join has at least one equality key, a batch-supported residual predicate, and
per-alias scoped projections on its inputs (and run in parallel across morsel workers via
`WorkerOp::HashJoinProbe`, including up to one `FULL OUTER JOIN` per pipeline tracked by a
lock-free `FullJoinProbeState` atomic matched-row bitset whose unmatched right rows drain in
build-table order after all probe morsels finish cleanly). `BatchStream::scopes()` carries table-alias
visibility (`ColumnScope::Both`, `QualifiedOnly`, `BareOnly`) without altering
`ColumnBatch` or `BatchSchema` for single-table queries, preserving exact `LEFT`, `RIGHT`,
and `FULL OUTER` join qualified (`MISSING`) versus bare (`NULL`/fallback) semantics. Set operations
(`UNION [ALL]`, `INTERSECT [ALL]`, `EXCEPT [ALL]`) also execute in the batch pipeline
via `BatchUnionOperator`, `BatchSetFilterOperator`, and multi-schema `BatchDistinctOperator`,
opening right-hand inputs lazily on `UNION ALL` and computing independent per-branch
projections. Non-equi cross/outer joins, complex table bindings, bare scans
(`SELECT *` over a regex or fixed format with nothing else) and unsupported expression
shapes retain row operators. Prefix LIMIT paths preserve
demand-driven parsing and expression evaluation so they need not read later invalid rows.

A join's rows follow its left input — each left row in order, with its matches in the right
input's order — so `a JOIN b` and `b JOIN a` are different queries and the inputs are never
swapped. The side the hash table is *built* on is a separate, physical choice
(`src/execution/join_build.rs`). By default it is the right input, probed by the left one.
An `INNER` or `LEFT` join (including `RIGHT` joins, which the logical planner desugars to
swapped `LEFT` joins) whose left input's plain files hold at most half the bytes of its right
input's is built on the left instead: the left rows go into a `HashJoinTable` (retaining
absent-key left rows for `LEFT` joins via `build_in_with_unmatched`); the right
input is read once, in the morsel workers where it qualifies (`WorkerOp::JoinKeyTag`),
keeping the rows whose key some left row has, each tagged with that key's bucket (plus a
first-active-row `-1` presence sentinel for `LEFT` joins so `saw_any_row`/`first_row_present`
match right row 0); the kept
rows are chained per bucket in arrival order (`HashJoinTable::build_bucketed`); and the left
rows are replayed in their order through the usual probe (`TableReplayStream`), which reads
each row's bucket instead of hashing its key. With several threads that join is the source
of a morsel pipeline (`PipelineSource::BucketJoin`): a morsel is a contiguous range of left
rows, cut by the number of candidate pairs before each row, so the workers emit the join and
run the filters, projections, partial aggregation and top-N above it, and the sinks keep the
left input's order as they do over a file. Because mixed/float `SUM` and `AVG` use exact
order-independent Kulisch summation (`ExactFloatSum`), all aggregates (`COUNT`, `MIN`, `MAX`,
`FIRST`, `LAST`, integer `SUM`, float `SUM`, and `AVG`) merge directly across ranges with
bit-identical results at every thread count. The output — rows, order, column names and
scopes, residual evaluation order and its first error — is that of the right-side build
(`bucketJoin_eq_joinSpec` in `lean/Logq/Join.lean`; `tests/join_build_side.rs`), and only the
right rows that match are retained. The choice reads the sizes of the plan's files and
nothing else: two `stat` calls, the same on every run. Standard input, gzip/zstd files and join
subtrees have no known size and keep the right-side build, as do the row operators. A left-side build that does not complete — an input fails, or the
tables exceed the memory they may retain — is discarded with its reservations, and the join
runs with the right-side build, which reads the inputs again and reproduces the rows and
the error the join had before the choice existed.

`logq explain` reports the top-level batch/row capability and the first fallback
reason, along with requested/resolved thread settings and an optional budget, and
for every hash join the side its table is planned to be built on with the two file
sizes compared (`Hash join build side: left (left input … bytes, right input … bytes)`).
It does not execute rows or promise that the input will qualify for parallel
scanning. Pass the same table mappings as the query; otherwise the CLI assumes
`it:jsonl=stdin`.

`logq explain --analyze` runs the query instead, discards its rows and prints the tree of
operators that ran, read from the executed streams (`src/execution/plan_trace.rs`): every
`BatchStream` and `RecordStream` describes itself (`describe`, by default its type name) and
lists the streams it reads (`plan_children`). The parallel sinks record what they were built
with — the source kind (`FileJson`, `ChunkedStream`, …), the worker count, how the input is
cut into morsels, the stages each worker runs, the aggregates and any top-N pruning — and
`BatchOrderByOperator` whether it is a top-N or a full sort. Because the tree comes from the
streams that executed, it cannot disagree with what ran; tests use it to pin a query to its
pipeline (`tests/explain_analyze.rs`).

### 5. Execution

Both interfaces use a pull model:

```rust
trait RecordStream {
    fn next(&mut self) -> StreamResult<Option<Record>>;
    fn close(&self);
}

trait BatchStream {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>>;
    fn schema(&self) -> &BatchSchema;
    fn scopes(&self) -> &[ColumnScope] { &[] }
    fn close(&self);
}
```

Row operators process insertion-ordered records. Columnar operators normally
process batches of up to 1,024 rows, using typed columns and selection vectors
to avoid converting rejected rows back into records. Supported expressions bind
function handles for repeated evaluation. Typed kernels operate on contiguous
numeric data and validity bitmaps; mixed values retain scalar semantics.

JSON, NDJSON and CSV consume the selected batch stream directly, borrowing string and
mixed-value cells instead of rebuilding a map per output row, and format large
results on several threads (see [Output](#output)). The row API and the table
consumer still use `BatchToRowAdapter` as needed. Both result interfaces
share pipeline selection, LIMIT guards and the query memory tracker. Duplicate
output names use the last occurrence consistently in projection, predicates,
sorting and serialization.

Trusted Float64 arithmetic can produce a typed output column directly for a
left-associated chain of addition by constants/root Float64 columns and
multiplication by Float64 constants. Every operation retains f64 rounding;
custom functions, integer overflow-aware arithmetic and unsupported trees use
the original evaluation path.

| Operation | Retained state |
| --- | --- |
| Scan/filter/project/limit | Current input buffers and batches; queued batches for parallel scans |
| COUNT/SUM/AVG/MIN/MAX/FIRST/LAST grouping | Group keys and accumulators, rather than every input row |
| Exact percentile / GROUP AS | Values or records captured for each group |
| Approximate aggregates | Sketch state per group |
| DISTINCT | Seen row keys (encoded); with worker-local DISTINCT, one key set per worker until merged |
| ORDER BY without LIMIT | The input batches as typed columns, plus one key entry and one order word per row; under `--max-memory`, one run's worth at a time, the rest in a temporary file |
| `SELECT *` over JSONL files | The lines of the rows in flight, as one string column; records only where rows are written |
| ORDER BY with LIMIT k | At most k candidate rows in a bounded heap; on an eligible parallel scan (k ≤ 16,384), one such heap per worker plus the consumer's merge heap |
| Cross/outer joins | Materialized join inputs |
| Hash join, built on the right input | The right input's rows with a present key (the columns the query reads) and their hash index |
| Hash join, built on the left input | The left input's rows with a present key and their hash index, plus the right input's rows whose key some left row has, each once, and one chain link per row |
| UNION ALL | Left stream followed by right stream |
| UNION DISTINCT | Concatenated stream plus deduplication state |
| INTERSECT/EXCEPT | Right-side membership or multiplicity state, plus distinctness state when needed |

Grouping still consumes its input before returning final results. Low-cardinality
grouping can use little retained state, while high-cardinality grouping can grow
with the input. Time-bucket grouping does not assume source timestamps are sorted.

### Predicate Semantics

WHERE and HAVING use Kleene three-valued logic, and every pipeline evaluates a
predicate with the same short-circuit rules as `Formula::evaluate_impl`: AND skips its
right operand only when the left one is FALSE, OR only when it is TRUE, so an UNKNOWN
left operand still evaluates — and can still fail on — the right one. The row filter
flattens an AND tree and evaluates the conjuncts in written order; the batch evaluator
(`batch_predicate.rs`) keeps TRUE and UNKNOWN bitmaps and evaluates each operand only
on the rows the row evaluator would. Both fold constant comparisons first. The Lean
model proves these evaluators equal, including which rows raise errors
([verification](verification.md)).

When several rows fail, every pipeline reports the error of the first failing row in
input order, as the row pipeline does by processing each row completely before the
next. The bitmap evaluator alone does not determine that row, because it evaluates one
operand over the whole batch before the next, so on its error path the batch WHERE is
evaluated again row by row up to the first failing row. A comparison of a computed expression with a batch constant (`lower(method) = 'get'`, `bytes * 2 > 1000000`), as well as computed `LIKE`/`NOT LIKE`, `IN`/`NOT IN` (including single-pass `Int64` membership), `InSet`, and `IS [NOT] NULL/MISSING` predicates, evaluates the operand with the column kernels of computed projections (below) over the rows the predicate evaluates, and evaluates the resulting column like a scanned one; where one of those rows fails, or the expression has no kernel for the batch's columns, the bound row evaluator decides. A batch stage that fails on a
row (WHERE, a pushed-down WHERE, a computed projection, time-bucket keys) passes on the
rows before it and raises the error on the next pull. Later stages can still fail on
those rows first, and a LIMIT they satisfy never sees the error.

A computed projection (`BatchExpressionOperator`) evaluates each SELECT-list expression
with typed column kernels where it has them (`batch_kernels/`): string functions (`lower`,
`upper`, `trim`, `ltrim`, `rtrim`, `substring`, `char_length`, `split_part`, `concat` (`||`),
`starts_with`, `ends_with`, `position`/`strpos`, `replace`, `regexp_like`), numeric functions
(`abs`, `floor`, `ceil`/`ceiling`, `round`), datetime functions (`date_part`, `time_bucket`,
`date_trunc`, `date_add`, `date_diff`, `year`/`month`/`day`/`hour`/`minute`/`second`, accepting
both `DateTime` and ISO-8601 / RFC 3339 `Utf8`/`DictUtf8` string timestamps, with `DictUtf8`
dictionary pushdown for unary string and timestamp kernels), formulas used as values (through
the bitmap evaluator), `CAST` between the scalar types, `COALESCE` and zero-copy bitmap-masked
`NULLIF`, checked `Int64` arithmetic and its `Float64` mixes, and `CASE` on selection bitmaps
(including `DateTime` branch merging). A kernel exists
only where the operand columns' types determine the result column; nested paths, other
functions and `Mixed` operands leave the whole expression to the bound row evaluator.
The first-failing-row rule is kept by a frontier: subexpressions are evaluated in the row
evaluator's order, each over the rows before the first failure found so far, and
expressions without a kernel are then evaluated row by row up to that point
(`frontier_eq_rowMajor`, `dictMap_eq_utf8Map`, `castColumn_spec`, `mergeBranches_spec` in
`lean/Logq/Kernel.lean`). Vectorized kernels also run under `--max-memory`, guarding only
uncompacted passthrough/borrowed moves on sparse selections so retained-byte accounting
stays exact.

### Where an Error Is Marked

A runtime error marks the operation that failed, not one like it elsewhere in the query. The parser
gives each operation that can fail its `Position` (`common/position.rs`), the bytes from there to the
end of the query, and every step hands it on: AST, desugaring, logical plan, optimizer, physical plan,
bound expression. It is no part of what an expression means. All positions are equal, so `abs(a)` in
SELECT and in GROUP BY is one expression, and the plans are the same with and without them.

| Operation | Marked at | Takes its place where |
| --- | --- | --- |
| call, `CAST`, arithmetic operator, sign | its name or symbol | the row evaluator, `BoundExpression::evaluate`, and `evaluate_column`: a kernel that moves the `Frontier` failed itself, its arguments ran before |
| comparison, `LIKE`, `BETWEEN` | its operator, or the `NOT` before it | `Formula::evaluate_in_env`, `BoundFormula::evaluate`. A failing batch of conditions is evaluated again row by row |
| `SUM`, `AVG`, `approx_percentile` of a value that is no number | the function's name | `AggregateDef::failed`, where the value is added |
| scalar subquery with several rows or columns; `IN` of a subquery with several columns | its parenthesis; `IN` or the `NOT` before it | `SemiJoinSet::eval_scalar`, `SemiJoinSet::build` |

The innermost operation wins (`ExpressionError::at` keeps a place that is there). An aggregate that is
written twice is computed once and marked where it stands first. An ungrouped aggregation adds a batch
to one aggregate after the other, so on an error `first_rejected` looks for the first row that any of
them rejects.

`Position::UNKNOWN` is for operations that the query does not write, such as the `AND` of a desugared
`BETWEEN`. An error without a position marks the start of the query and never another operation. That
is so for a `SUM` outside of 64 bits, which is only noticed when the group is returned.

### Parallel Morsel Pipeline and Aggregation (`execution/pipeline/`)

`--threads 0` uses `available_parallelism`; `1` selects sequential execution.
The unified morsel-driven pipeline planner (`src/execution/pipeline/planner.rs`)
decomposes composable subtrees (`DataSource -> [AttachScope | HashJoinProbe | Filter | Map]*`,
or the same stages over a join built on its left input)
into a `PipelineSource` and a bottom-up chain of `WorkerOp` stages executed inside
parallel workers. A source is one plain file of at least 16 MiB read in newline-aligned
ranges (JSONL, a fixed format, or a regex format: `FileJson`, `FileFixed`, `FileRegex`), the
shards of a JSONL, CSV/TSV, fixed-format, or regex-format table, one per task and opened by the
worker that scans it, gzip and zstd shards included (`JsonFiles`, `CsvFiles`, `FixedFiles`,
`RegexFiles`), or a unified record-aligned `ChunkedStream` (`src/execution/pipeline/chunked.rs`)
for any single compressed file (`.gz` or `.zst` across JSONL, CSV, TSV, regex, and fixed
formats), standard input of every format (`ChunkInput::Stdin`, read once with transparent
gzip/zstd decompression; `stdin_reads_in_batches`), as well as single plain CSV/TSV files of at
least 2 MiB (using a 3-state quote-aware RFC 4180 framer so multiline quoted fields are never
split across chunks). `ChunkedStream` feeds `MorselStreamingStream`,
`MorselAggregateStream`, `DISTINCT`, `MorselTopNStream` (`ORDER BY ... LIMIT k`), and `HashJoin` probing while
preserving exact chunk order, earliest-error precedence, demand-driven cancellation, and
`--max-memory` accounting (falling back to sequential streaming below 2 MiB so tight budgets stay
available to stateful operators). Smaller plain files are scanned sequentially by the same batch
scan operator:

- **`MorselStreamingStream`** (`streaming_sink.rs`): schedules 256 KiB newline-aligned file
  morsels dynamically across workers with per-slot targeted condition variables,
  bounded reorder queues, sparse-batch compaction (`compact_if_sparse`), exact
  first-failing-row error cutoff, demand-driven `LIMIT` cancellation, and shared
  `--max-memory` tracking. Filters, simple/expression projections, and hash-join
  probing all execute inside workers without serializing intermediate batches onto
  the consumer thread.
- **Parallel Batch Hash Join** (`batch_hash_join/` + `WorkerOp::HashJoinProbe`):
  builds a read-only `Arc<HashJoinTable>` once from the right-hand batch stream
  (using specialized `Empty`, `DenseInt64` L1 array lookup, `SparseInt64`,
  zero-copy `SingleUtf8`, 64-way parallel radix-partitioned `PartitionedUtf8` /
  `PartitionedInt64` for large build sides `>= 65,536` rows when `threads > 1`,
  or `Generic` hash indices with compact columnar build storage
  and cross-type `f64_to_exact_i64` float probing),
  then probes it lock-free across all left-side morsel workers — fusing scan,
  probe, filter, projection, and worker-local partial aggregation (`MorselAggregateStream`)
  into one parallel pipeline (`MorselStreamingStream`, `MorselAggregateStream`, and
  `MorselTopNStream` — including parallel `FULL OUTER JOIN` probing via lock-free
  `FullJoinProbeState` with post-EOF unmatched right-row draining). When the table is built on the left input instead
  (`join_build.rs`), the workers first probe it with the right input's morsels
  (`WorkerOp::JoinKeyTag`) and hand the matching rows on in input order to the
  thread that stores and chains them (the one sequential step); the join is then a
  `PipelineSource::BucketJoin`, whose morsels are ranges of left rows, and the same
  workers emit it and run the stages above it.
- **Chunk sizes and high-cardinality merging of a `ChunkedStream`**: streaming pipelines cut
  256 KiB chunks; aggregation, DISTINCT and top-N start at 512 KiB and, without a memory budget,
  double every 8 chunks up to 2 MiB (`ramped_chunk_bytes`), since every chunk costs aggregation
  a partial state. The sizes depend on the chunk index only, so chunk boundaries stay deterministic
  across thread counts (and exact `ExactFloatSum` guarantees identical float results regardless
  of chunking). The consumer merges each chunk's partial state into the states before it; once a chunk's keys are
  mostly new, the following states are held unmerged and merged at the end by the partitioned
  parallel merge, until a 1-in-64 sample of the held key hashes (`RepeatProbe`) shows a chunk
  repeating more than half of its keys, which returns to merging one by one.
- **`MorselAggregateStream`** (`aggregate_sink.rs`): schedules one contiguous file range
  per worker (or lazy per-file shards, or `ChunkedStream` segments), runs the
  worker operator chain directly into worker-local `PartialAggregateState`s, and
  merges states in exact morsel order.
- **`MorselTopNStream`** (`top_n_sink.rs`): `ORDER BY … LIMIT k` with single-name sort keys.
  Each worker keeps one `ColumnTopN` across every morsel it claims (a file range, a shard, the
  chunks of a stream source in whatever order the workers win them) and offers it the
  batches of its operator chain; the consumer merges the workers' candidates by
  `(keys, position)`. A failing morsel stops later morsels from being claimed or finished,
  while every earlier one is read to its end, so the error is the first failing row's in
  input order.

#### Progress of a parallel scan (`progress.rs`, `feed.rs`)

Every sink works on morsels ahead of a consumer that takes their output in input order, under one
budget with operators above that may keep most of it. Four concerns are kept apart:

| Concern | Owner |
| --- | --- |
| Accounting: how many bytes are held, by whom, given back on drop | `MemoryTracker`, `MemoryReservation` (`execution/memory.rs`) |
| Admission: what a batch or chunk does that finds no room | `Turn::when_refused`, `Turn::headroom`; retained state asks `spill::try_admit_spillable` |
| Progress: which morsel may be worked on, which is due, which are useless after a failure | `MorselWindow` |
| Synchronization: locks, condition variables, who wakes whom | `OrderedExchange`; the table at the top of `progress.rs` lists every wait |

The first three are plain functions of plain data. The streaming, aggregation and top-N sinks and
`ordered_parallel.rs` share them.

**Why a scan goes on.** The due morsel is always inside the window. An item in flight that is refused
memory waits only while an earlier one is left whose reader will give its room back
(`Turn::ReadAhead`, `Turn::Queued`). The one that its reader waits for (`Turn::Next`) passes uncharged,
because the operators above keep their state until they have it. At most one batch and one chunk of a
scan can be next, so no more than these two are ever outside the budget, and below
`MIN_HASH_SPILL_BUDGET`, where nothing above can spill, the query fails instead. A top-N worker reads
its batches itself, so each of them is next: it spills its heap, tries once more, and goes on, which
makes one batch for each worker there (`reserve_worker_batch`).

**Who wakes whom.** The consumer wakes one worker per morsel that it takes. Any worker can claim the
next file morsel, but a chunk already received belongs to one: `ChunkFeed::next` keeps the receiver
locked until its chunk is inside the window, so the only worker waiting there is the one that is due.
Failures, the end of the input and cancellation wake everybody. Waits have no timeout:
`MemoryTracker::wait_until` registers the waiter before it looks, so a release cannot fall between.

**Ending a scan.** `OrderedExchange::cancel`, then `ScanThreads::stop`: stop the framer, join the
workers, end the framer. A pipe can stay open and silent for ever, so nobody waits for a read. Around
every read the framer leaves the channel's sender and the charge of its unfinished chunk in
`FramerLink`; a stop takes both, which ends the workers that wait for a chunk and gives the memory
back. The thread itself ends with the next byte, the end of the pipe or the process. A morsel is opened
inside the code that reports its errors, so a panic there is an error of the query too.

**To add a sink**, give it an `OrderedExchange` with a slot type, get morsels from `MorselFeed::next`,
report through `update`, `finish` and `MorselFeed::fail`, and end with `cancel` and `ScanThreads::stop`.
`MorselFeed::next` takes a `Worker`, which a thread gets from its `WorkerGuard` on itself and cannot
send on: the consumer is the one that opens the window, so it must never wait for it. To hand each
worker a first morsel before it starts, as the aggregation sink does so that a thread that starts late
still has work, the starting thread uses `MorselFeed::first`, which takes what the window holds and
does not wait.
Charge batches that wait to be taken with a `Turn`; state that is retained has to spill. A new wait
belongs in the table in `progress.rs`, with the event that ends it.

**Giving memory back.** Every charge is a `MemoryReservation` that its owner drops, so nothing counts
them together but a test: `app/reservation_tests.rs` runs a query for each stateful operator and each
sink to its end, to an input error and to a reader that goes away, on one thread and on several, with
and without spilling, and expects the query's tracker at zero once the stream is dropped. Give a new
operator that keeps state a query there.

`COUNT(DISTINCT x)` is planned as two groupings when every aggregate of a GROUP BY is
`COUNT(DISTINCT x)` of one plain column that is not a key (`rewrite_count_distinct` in
`logical/optimizer.rs`): `GROUP BY keys, x` with no aggregate, then `COUNT(x)` per `keys`.
The first grouping keeps one row per distinct `(keys, x)`, NULL and MISSING `x` included, and
takes the parallel path with its partitioned merge; `COUNT(x)` skips the absent rows, so a
group whose `x` are all absent still counts 0 (`countDistinct_eq_count_of_dedup`). When the
first grouping runs in parallel, the second is not a separate operator: the planner
(`try_build_parallel_distinct_counts`) gives the `MorselAggregateStream` of the first grouping
the outer keys and counts (`with_distinct_counts`), and it counts where it merges its states
(`PartialAggregateState::finish_distinct_counts`). The merge leaves one owner per distinct
`(keys, x)` — the first in task and group order — in one of its partitions, chosen by the
pair's hash; each partition walks its owners, splits each encoded key into the outer key and
`x` (`skip_any_encoded_value`), and counts the owners whose `x` is present per outer key;
the partitions' tables are added up in parallel shards of the outer keys
(`countDistinct_eq_sum_partition_counts`); and each outer group is emitted where its first
owner stands, with that owner's key values. That owner is the outer key's first row, so the
groups come out in first-occurrence order with the first row's spellings, as the second
grouping emitted them. No `(keys, x)` row is built, and nothing runs on one thread over all
pairs. Under `--max-memory` a first grouping that spills is read back from disk and counted by
an outer `BatchGroupByOperator`, as before.
`PERCENTILE_DISC` aggregates in the workers too: a state holds its chunk's values in input
order, and the states concatenate in task order into the sequential list. The rank is then
selected in linear time under (value, input position), which returns the element the stable
sort put there (`stableSort_get_eq_ranked`). `APPROX_COUNT_DISTINCT` aggregates in the workers and spills to disk as well: its 256-register
HyperLogLog sketch (`HllState`, `execution/types/accumulator/hll.rs`) hashes canonical `Value`s
with a fixed key, serializes its registers losslessly into LZ4-compressed spill partitions, and
merges register by register, giving bit-identical estimates across threads and `--max-memory` spill.

Eligible COUNT/SUM/AVG/MIN/MAX/FIRST/LAST plans accumulate groups locally in workers and merge
partial states in task order (integer-only `SUM` uses checked 2-limb `i128` accumulation with checked `Int64` finalization; `MIN`/`MAX` use family-partitioned `ExtremumState`). A state keeps its groups flat, in first-occurrence
order: one byte arena of canonical key encodings, the accumulators with a fixed
stride per group, and each group's key hash, computed once by the worker that
groups the key's first row. Merging and table resizes reuse the stored hashes.
When every worker produces one state, the consumer keeps them all; from 65,536
groups in total it partitions the groups by hash, merges the partitions in
parallel and builds each task's share of the output in parallel, as several
batches in order. Fewer groups, or more tasks than workers, merge serially.
Other aggregate shapes keep their supported sequential operator path.

Eligible `SELECT DISTINCT` plans take the parallel aggregation route, grouping by
every projected column with no aggregates. Merging the worker states in task order
keeps the first occurrence of each row in input order, which is what the
streaming DISTINCT operator emits (`dedup_chunks` in
[verification](verification.md)). A LIMIT above DISTINCT keeps the streaming
operator, so input after the requested rows stays unread. With `--max-memory`,
DISTINCT also keeps the streaming operator: each worker would retain its own copy
of a key that occurs in several chunks.

`SELECT *` over JSONL files has no fixed set of columns, so its rows cannot be
batches of fields. They are batches of *lines* instead (`star_scan.rs`): the scan
decodes only the fields the WHERE and the ORDER BY read and keeps each row's line —
the bytes `read_line` would frame, line ending included — in a last string column
(`JsonProjection::with_line`). Filter, full sort (spilling under `--max-memory`) and
bounded top-N run as the batch operators on those columns, in parallel where the
source allows. The record is decoded from its line, with the row reader's decoder,
only for a row that is written: on the formatting threads for NDJSON and JSON, and
through `StarRecordStream` for CSV, the table and the row API. Decoding last gives
the rows of decoding first (`lateFilterSort`, `lateFilterTopN` in
[verification](verification.md)); the scan validates every line it consumes, so the
errors are the row reader's too. A LIMIT without ORDER BY, stdin, and a predicate
that may read any field (a wildcard path, a subquery) keep the row reader: the first
must not read past the rows it returns.

A full `ORDER BY` (no LIMIT) on the batch pipeline keeps its input batches as
typed columns (`columnar_sort.rs`) and builds one fixed-width entry of `u64` words
per row: for each key an optional type-tag word — present when the column holds
NULL, MISSING or more than one type class — and an order-preserving payload (the
sign-flipped `i64`, the binary64 total-order key, or a big-endian string prefix as
wide as the column needs, up to 32 bytes), then the row's position. Entries are
sorted in parallel as plain words; because the position comes last, the unstable
sort returns the stable sort (`map_fst_eq_stableSort` in
[verification](verification.md)). Where a prefix cannot decide — a string past its
prefix or containing NUL, numbers at or beyond ±2^53 in a column mixing Int and
Float, sub-microsecond timestamps, keys that did not fit into eight words — the
values are compared through the columns before the next key is consulted. Output
batches are gathered from the retained columns in sorted order, by worker threads
a bounded number of batches ahead of the consumer (`ordered_parallel.rs`).

Under `--max-memory` (at least `MIN_HASH_SPILL_BUDGET = 128 KiB`), all five stateful batch
operators spill to LZ4-compressed anonymous temporary files (`src/execution/spill/`,
per-pass / per-partition `Arc<File>` disk reclamation and `TypedColumnBuilder` spill drains).
Every block of such a file has a CRC-32 of its two lengths and its stored bytes (`spill/io.rs`), which
is checked before the block is decompressed. The decoders behind it check lengths and tags only, and
zeros pass for a row without columns, an empty text or an empty group. A block that is whole but stands
in the wrong place is not noticed.

- **External `ORDER BY` & Top-N (`sort_spill.rs`, `columnar_top_n.rs`)**: when retained rows (or
  a bounded `ColumnTopN` / `BoundedTopN` heap) no longer fit — or would leave too little budget
  for upstream parallel scan queues — they are sorted and written as an LZ4-compressed run
  (keeping `ColumnTopN`'s running cutoff across spills), then merged in one or more passes
  (`kWayMerge_eq_stableSort`, `kWayMerge_passes`, `topNSpillToRuns_eq_take`,
  `topNSpillToRuns_passes`), reclaiming each pass's temporary file immediately when the next pass
  consumes it. Both the batch pipeline and the row pipeline (`sort_records`, `top_n_records`,
  covering `SELECT * ... ORDER BY <expr> LIMIT`) spill the same way.
- **External `GROUP BY` & Ungrouped Aggregates (`batch_groupby/{spill,ungrouped_spill}.rs`, `MorselAggregateStream`)**: when retained groups
  exceed the budget (or a per-worker soft flush threshold), partial states (including lossless
  encoded states for all exact SQL/PartiQL accumulators, 256-register HyperLogLog `approx_count_distinct`,
  and T-Digest centroids for `approx_percentile`) are hash-partitioned into `P`
  LZ4-compressed partitions multiplexed into one shared anonymous `SpillFile` per worker
  (`PartitionedSpillWriter` with multi-extent `SpillSegment`s read via positional `pread`),
  merged in parallel across budget-bounded workers (falling back to serial full-budget merge,
  one-pass heavy-key isolation via `UngroupedSpill` for single oversized groups of
  `COUNT/SUM/AVG(DISTINCT)` and `PERCENTILE_DISC`, and recursive skew repartitioning up to depth 4
  under fresh seeds), and k-way merged by
  `first_seq` to restore exact first-occurrence group order (`spillGroupBy_eq_groupAcc`).
  Ungrouped `COUNT(DISTINCT)`, `SUM(DISTINCT)`, `AVG(DISTINCT)`, and `PERCENTILE_DISC` also
  spill externally (`ungrouped_spill.rs`).
  `MemoryTracker` is lock-free (`AtomicUsize`) with per-reservation chunked local headroom
  (`MemoryReservation::add_buffered` / `flush_headroom`) to avoid cross-core contention.
- **External `DISTINCT` (`batch_distinct.rs`, `stream/setop.rs`)**: both the batch pipeline
  (`BatchDistinctOperator`) and the row pipeline (`DistinctStream`, covering `SELECT DISTINCT *`
  and `stdin`) gate in-memory seen-key growth through the shared `spill::try_admit_spillable`
  policy (`spill::hash_index_soft_limit` + `MIN_SPILL_HEADROOM` = 48 KiB) so an outer `UNION`
  leaves merge/spill headroom for lazily opened sibling or child operators, and release their
  seen-key table and reservation immediately upon reaching EOF. On overflow, seen keys and
  remaining rows are hash-partitioned into `P` LZ4-compressed buckets inside one shared `SpillFile`,
  deduplicated independently per bucket (with recursive skew repartitioning), and k-way merged
  by input sequence number (`spillDistinct_eq_dedup`).
- **External Grace Hash Join (`grace_join.rs`, `batch_hash_join/grace_spill.rs`, `stream/join.rs`)**:
  when a right-side `HashJoinTable` (or row-pipeline `HashJoinStream`, e.g. `SELECT * FROM a JOIN b`)
  outgrows `--max-memory`, both pipelines run through the shared `GraceBackend` / `GraceDrain` /
  `GraceErrorState` driver in `grace_join.rs`: both build and probe inputs are hash-partitioned
  into `P` LZ4-compressed segments multiplexed onto shared `SpillFile`s (bounding file descriptors
  well under macOS's default `ulimit -n 256`, preserving exact `TypedColumn` layout or `Record`
  scopes, with dedicated absent-key lanes for `NULL`/`MISSING` keys on outer joins and global
  `right_seq` tracking for `FULL OUTER JOIN`), probed per partition (recursively repartitioning
  buckets skewed across distinct keys and failing fast only when all right rows share one
  identical join key), and k-way merged by `(left_seq, match_idx)` (with unmatched `FULL OUTER`
  right rows ordered after all left rows by `(u64::MAX, right_seq)`) using one shared
  `seq > err_seq` cutoff rule so output order and globally earliest residual error match
  in-memory execution (`graceHashJoin_eq_joinSpec`, `fullHashJoin_eq_fullJoinSpec`).
- **External `INTERSECT` / `EXCEPT` (`setop_spill.rs`, `batch_setop.rs`, `stream/setop.rs`)**:
  both the batch (`BatchSetFilterOperator` / `RightRowBag`) and row (`IntersectStream` /
  `ExceptStream` / `TrackedSetOpRightBag`) pipelines share `RightKeyIndexBuilder`,
  `SetFilterMode`, `SetOpLeftPayload`, and `eval_spilled_setop_partition` in `setop_spill.rs`.
  Each builder derives its soft limit from the query's *currently available* memory while reserving
  `MIN_SPILL_HEADROOM` (48 KiB) for sibling/downstream merges (`spill::hash_index_soft_limit` /
  `spill::would_breach_spill_headroom`), transitions to `P` LZ4-compressed hash-partitioned buckets
  on overflow (with recursive skew repartitioning), evaluates each partition with exact
  multiset/distinct semantics and dynamic schema alignment (`EXCEPT` without `ALL` deduplicates
  left rows in first-occurrence order), drops its state immediately upon reaching EOF (`Done`), and
  k-way merges by left sequence number (`partitionedIntersect_eq_intersect`,
  `partitionedExcept_eq_except`).

Streaming queries that fit within a tight budget still run below `MIN_HASH_SPILL_BUDGET`
(128 KiB), whereas stateful hash-spill operators that exceed a budget below 128 KiB, single
oversized join keys, or non-equi joins
return `MemoryBudgetExceeded`. Spilled output streams cap emitted batches adaptively via
`spill_output_batch_bytes(budget)` so downstream operators (such as `ORDER BY ... LIMIT k`)
stay comfortably inside the shared budget.

Eligible `ORDER BY … LIMIT k` plans (k ≤ 16,384) run one bounded top-N heap per
worker over the projected rows (`MorselTopNStream`), spilling worker heaps to sorted
`SpilledRuns` and k-way merging them when `--max-memory` is tight so execution remains
monotonic across budgets and thread counts. A worker keeps its heap across all the
morsels it claims — its contiguous file range, its shards, or any of a stream source's
record-aligned chunks — so a chunk's rows are only admitted when they beat the worst of the
`k` best rows that worker has seen, rather than starting a new heap whose first `k` rows all
become candidates. The heap (`ColumnTopN`, `columnar_top_n.rs`) compares a candidate's sort
keys in place against its worst row's — typed cells, strings borrowed from the column — and
copies only admitted rows out of the batch, as one `Vec<Value>` each. Every row carries its
input position `(morsel, row in morsel)`; rows tied on every key are ordered by it, inside
the heaps and in the consumer's merge of the workers' candidates by `(keys, position)`, so the
result is exactly the sequential stable sort's first `k` rows at every thread setting and for
every assignment of morsels to workers, duplicate keys included (`topN_worker_heaps` in
[verification](verification.md)). The one-thread `BatchOrderByOperator` top-N and the
per-batch pruning above a parallel GROUP BY use the same heap, with the input index as the
position. Nested-path sort keys keep the row-wise heap (`BoundedTopN`) per task, merged by
the consumer's heap in task order (`topN_flatten`). When the same plan shape sits above an
eligible parallel GROUP BY, the merged output batches are instead each pruned to their local
top k in parallel before the consumer's heap. Larger LIMITs keep the single consumer heap:
per-worker heaps would multiply retained rows by the worker count.

Input files must not change during a query. Plain non-CSV files are read at offsets into
one 264 KiB window per worker (`FileRangeReader`), never mapped: only the windows
in use are resident, and a file that shrinks ends its ranges early instead of
faulting — but the rows of a file that is rewritten under a query are unspecified.
Each reader finds its own line boundaries: it starts one byte before its range to
see whether a line begins exactly there, and reads past the end to the newline of
its last line. Worker cancellation and teardown must
also preserve LIMIT behavior, earlier input errors, and ordered aggregate semantics.

### Memory Budget

`--max-memory` applies a shared soft estimate to retained execution state in both
pipelines. Operators reserve estimated bytes for owned keys, values, records,
hash structures, candidate rows, and materialized batches. When `--max-memory` is at least
128 KiB (256 KiB recommended minimum for mixed-type JSON inputs), `ORDER BY`, `GROUP BY`, `DISTINCT`, `HashJoin`, and `INTERSECT`/`EXCEPT` spill to
LZ4-compressed temporary files (above); smaller budgets or unspillable operators return
`MemoryBudgetExceeded`.

A batch moving between operators is in flight, not retained, and never fails a query that can
spill. The sinks of parallel workers account for the batches they hold, and what does not fit waits or
passes by the rule of [its turn](#progress-of-a-parallel-scan-progressrs-feedrs), even a single record
larger than the budget. A `MorselTopNStream` worker spills its heap and then offers the batch row by
row. The projection stage of a worker (`WorkerOp::ExpressionProject`) therefore charges nothing itself,
and on one thread a computed batch that does not fit beside the operators above it passes uncharged, as
a scanned batch does. More threads, or a larger budget that admits more workers, must not fail where
one thread or a smaller budget succeeds. Likewise the rows a top-N has kept are its answer: they are
cut into batches as they are asked for and stay charged as rows, without a second reservation for the
output.

A hash join's tables are charged to the budget, or to a 512 MiB build ceiling when no
budget is set. Built on the right input, a join retains every right row with a present
key. Built on the left input, it retains the left rows and only the right rows that
match — far less for a selective join, and at most the left table more than the
right-side build when every right row matches — and both tables are charged to the one
budget or ceiling. If that charge fails, the left-side build is dropped and the join is
built on the right input instead, so the join's own tables never exceed a budget that the
right-side build fits. What the left table adds when every right row matches is charged
for the life of the join and is not available to the operators above it.

**Watching a query (`src/execution/probe/`).** The tracker is the one thing that every operator and
every thread of a query has. So whatever watches a query is carried by it: each file, transfer,
charge, wait and worker is noted with the query it belongs to, and a test names one of these events to
fail. Two queries in one process do not see each other, and there is no global counter, variable of the
environment or thread-local that says what fails. Spill files are therefore made with the tracker
(`SpillFile::create(&memory)`), also where no budget is set. Transfers fail below the loops that repeat
them, at the call to the system, so those loops are tested too. A charge says which function asks and
what its reservation holds. A refused one leaves the total as it was, and giving memory back cannot
fail. `cfg(any(test, feature = "bench-internals"))` chooses `on.rs`. A default build has `off.rs`, whose
types are empty and whose calls do what the system does, and no switch, message or argument of this.
[verification.md](verification.md#faults-on-both-sides-of-a-boundary-scriptsfault_boundary_fuzzpy) says
how it is used.

The estimate is not heap usage or an RSS cap. Scanner read windows, output
formatting buffers, and allocation overhead sit outside it. In
particular, the default table renderer buffers all displayed rows separately.
Use NDJSON or CSV for large results. Memory estimates and actual peak RSS must
be measured and reported separately in performance work.

## Data Model

The runtime `Value` in `common/types.rs` includes:

```rust
enum Value {
    Int(i64),
    Float(OrderedFloat<f64>),
    Boolean(bool),
    String(CompactString),
    Null,
    Missing,
    DateTime(chrono::DateTime<chrono::FixedOffset>),
    HttpRequest(Box<HttpRequest>),
    Host(Box<Host>),
    Object(Box<LinkedHashMap<String, Value>>),
    Array(Vec<Value>),
}
```

An `HttpRequest` is what a client sent, so it need not be a request line. One that is not is held as
it is in `url_raw`, with an empty method and version, which no request line has; `Display`, which
output and ordering use, then gives that text, and `HttpRequest::from_parts` reads it back from a
temporary file. Reading a `request` field therefore never fails. In the same way, a function over a
URL or an address in a log is `NULL` if it cannot read it, and an error only if the query is wrong: a
value of another type, or a malformed CIDR block (`functions/url.rs`, `functions/host.rs`).

`Record` wraps an insertion-ordered `Variables` map. Object and array paths resolve
nested JSON values. Integers are signed 64-bit (`i64`); floats are IEEE 754 binary64
(`f64`). Integer-only `SUM` accumulates in exact checked `i128` state and finalizes
to checked `Int64`; mixed/float `SUM` and `AVG` return `Float64`. JSON integers outside
`i64::MIN..=i64::MAX` (including `u64 > i64::MAX`) and non-finite floats (`1e309`)
return explicit numeric-range errors, including inside pruned/ignored fields; `-0`
parses as `Float64(-0.0)`. Integer arithmetic uses checked operations so overflow is
an error in both debug and release builds.

Equality, hashing, grouping, joins, and ordered comparisons unify `Int64` and `Float64`
without rounding `i64` through `f64` (`1 = 1.0` is true, `0 = 0.0 = -0.0` share one
canonical key and hash, `9007199254740993 > 9007199254740992.0`, and `i64::MAX < 2^63`).
See [the numeric migration specification](reference/numeric-migration.md) for the
implemented contract.

NULL means an unknown value; MISSING means an absent field. Both participate in
three-valued arithmetic/comparison logic. Per PartiQL §8 and §11.1.1, `IS MISSING` matches
only `MISSING`, `IS NULL` matches both `NULL` and `MISSING`, and `GROUP BY`, `DISTINCT`,
and set operations unify `NULL` and `MISSING` into one key (`GROUP BY` emits `NULL`;
`DISTINCT` and set operations preserve the first-seen representation). Boolean logic
includes rules such as `NULL AND FALSE = FALSE` and `NULL OR TRUE = TRUE`.

Typed columns represent Int64, Float64, Boolean, UTF-8, dictionary UTF-8,
DateTime, or Mixed values. Their `missing` bitmap marks field presence, and their
`null` bitmap marks non-NULL values. A value is readable only when both bits are
set. Dictionary strings and typed kernels must preserve the same results as
their ordinary UTF-8 and row equivalents. A `DateTime` column holds UTC instants in
microseconds; timestamps with another offset or a finer fraction stay `Mixed` values.

Timestamps (`Value::DateTime`) keep the UTC offset they were written with and nanoseconds.
Equality, hashing, grouping and ordering compare instants; `time_bucket`, `date_trunc`,
`date_part` and the field functions work on the local clock of the timestamp's own offset;
output prints chrono's form, `2026-07-11 00:05:00.137 +00:00`. The ELB/ALB `timestamp`
fields, CLF/combined timestamps and `datetime:` regex captures are parsed by their readers.
JSONL and CSV timestamps are strings, which every date and time function reads where it takes a
timestamp, and `CAST(x AS TIMESTAMP)` (alias `DATETIME`) turns into one, with the same parser
(`datetime::parse_rfc3339_bytes`): `YYYY-MM-DD`, optionally followed by `T`, `t` or a space and
`hh:mm:ss` with an optional `.` fraction (nine digits kept), then an optional offset — `Z`/`z`,
`±HH:MM`, `±HHMM` or `±HH`, possibly after a space (as logq prints timestamps, so its output
reads back); none means UTC, and a date alone is its midnight, UTC. Text that is
not a timestamp is the function's `Invalid Arguments`, or the cast's `Type Mismatch`
(`try_cast(x, 'timestamp')` gives NULL). A fast ASCII path, small enough to inline into the
column kernels, reads the usual RFC 3339 spellings (`Z` or `±HH:MM`, up to nine fraction
digits); every other spelling goes to an out-of-line reader of the whole grammar
(`parse_timestamp_spellings`), and what that does not read to `chrono`'s RFC 3339 reader, which
adds only the Unicode minus sign in a `−HH:MM` offset. The ELB/ALB time-bucket grouping (`TimeBucketProjection`) reads text the same
way, so ALB's `request_creation_time` string buckets on every pipeline.

DuckDB 2.0.1's `ts::timestamp` reads such text too but drops the offset (keeping the local
clock) and the digits past microseconds; with one offset throughout a column both answer alike
(the 1 GB benchmark queries are answer-checked against it). With mixed offsets they group
differently: for `10:13Z`, `10:13+02:00` and `08:13Z`, 1-hour buckets are `10:00 +00:00`
(1 row) and `10:00 +02:00` (2 rows: the same instant as `08:00Z`, shown with its first row's
offset) in logq, and `08:00` (1 row) and `10:00` (2 rows) in DuckDB. The spellings differ at
the edges: both reject leap seconds (`23:59:60`) and a comma before the fraction; only logq
reads a lowercase `t` or `z` and the Unicode minus sign; DuckDB alone reads others, such as
fields of other lengths (one-digit months, days and hours; three- or five-digit years), a
missing seconds field, `24:00`, an empty fraction, offsets of 24 hours or more or with 60
minutes, `UTC`, and leading or trailing spaces. Over 33,874 generated and mutated spellings both
read the same local clock wherever both accept the text. `n days` buckets other than 1, 2, 3 and 6 days start on
different days (logq counts them from 0000-12-31, a Sunday; DuckDB from Monday 2000-01-03),
`date_diff` measures elapsed whole units truncated toward zero where DuckDB counts calendar
boundaries crossed, `date_part` returns a float (`millisecond` in `0..999`, matching `millisecond()`)
where DuckDB returns an integer (`millisecond` in `0..59999`), and `date_part`, `date_trunc`,
`date_add`, and `date_diff` accept both singular and plural unit names consistently.

## Log Format Readers

`ReaderBuilder` constructs readers for paths, sorted file lists, or stdin.
Compression is detected from extension (`.gz`, `.zst`, `.zstd`) or magic bytes
(gzip `1f 8b`, zstd `28 b5 2f fd`) for both files and `stdin`. Decoding supports
concatenated gzip members and multi-frame zstd streams with errors propagated from
later frames. Fixed-format schemas describe field names and types; tokenization handles
quoted log fields. Custom TOML regex definitions supply named captures and optional
types. CLF and combined formats use built-in regex definitions through the same reader layer.

CSV (`csv`) and TSV (`tsv`) inputs share one RFC 4180 parser and dynamic cell typer
(`src/execution/csv_batch_scan.rs`) across the row reader (`stdin`, `SELECT *`, prefix `LIMIT`)
and `CsvBatchScanOperator`: UTF-8 BOM stripping on the header row, `"..."` quoting with `""`
escapes and embedded delimiters/newlines, strict quote and UTF-8 validation on all fields,
column pruning (byte-skipping unprojected columns on the SIMD fast path), typed column
construction (`Int64`/`Float64`/`Boolean`/`Utf8`, promoting to `Mixed` on heterogeneous
batches), `NULL` for empty unquoted cells or shorter rows, `String("")` for quoted empty
cells, and `MISSING` for queried columns absent from a file's header. Multi-file CSV/TSV
globs support differing column orders and optional columns across shards.

JSONL requires one JSON object per line. `json_reader.rs` uses serde visitors
directly: selected scalars can enter column builders without an intermediate
JSON DOM or record map. Each reader compares a row's root keys with the previous
row's keys at the same positions and hashes only the keys that differ; it
remembers at most 256 positions and keys of at most 64 bytes. Required-field analysis avoids retaining unused roots,
but discarded values still undergo JSON validation. Selected nested values
remain dynamic objects/arrays; absent fields become MISSING. Blank/whitespace-only lines
are skipped and a leading UTF-8 BOM at byte 0 is stripped while preserving physical
1-based line numbers; non-object roots, mid-file BOMs, malformed values, and trailing
JSON are errors for consumed lines (or skipped with a stderr summary under `--on-error skip`).
A prefix LIMIT can stop before later lines are consumed.

## Output

`app::run_with_options` consumes the result and formats output:

- **Table:** Custom aligned ASCII table writer (`src/app/table_output.rs`) with column headers, heterogeneous column-name union, compact JSON for nested values, compact scientific notation for extreme floats, batch/star/row streaming, and `--max-memory`-aware temporary file spill. A cell is measured and written as its `display_text`: control characters as JSON escapes (`\t`, `\r`, `\u001b`), so that a terminal shows them instead of acting on them, and a line feed as a new line of the cell.
- **CSV:** RFC 4180 CSV writer (without a header by default; pass `--header` to emit one), serializing `NULL`/`MISSING` as empty fields, nested objects/arrays as compact JSON strings, and extreme floats in compact scientific notation. A plan that names its columns (`static_plan_columns`) is streamed. When each record brings its own fields (`SELECT *` over JSON, `t.*`), the columns are the names of all of them in the order they first appear, and every row has one field per column: the rows wait for the last one as formatted fields in a `RowBuffer` (`src/app/row_buffer.rs`, which the table writer uses for its cells as well), in memory up to 16 MiB (half of `--max-memory`) and in a temporary file past it, and a query that fails writes none of them. `--header` adds the line of names and changes nothing else.
- **JSON:** writes one array incrementally, deferring `[` until the first row is emitted (so row-0 errors leave stdout clean).
- **NDJSON:** writes one object per line.

CSV, JSON and NDJSON take batches when the plan produces them
(`app/batch_output.rs`): each batch is formatted into one byte buffer and written
with one call. After 16 batches, up to eight threads format batches while the
calling thread keeps pulling — at most twice that many batches ahead of the one
being written — and writes the buffers in batch order. The bytes are those of the
row writers. For a `SELECT *`, whose batches carry lines, the formatting threads
decode each record and write it as the row writer does; its CSV goes through the
row writer itself, which checks that every record has as many fields as the first. When the stream fails, every batch it returned first is written
before the error is reported.

JSON output encodes both MISSING and NULL values as `null`; explicit projection
therefore loses that distinction. Star projection only carries fields present
in its source record. Serialization uses serde_json. Query and output failures
propagate to a nonzero CLI exit;
streaming formats may have already produced partial output, including an
unclosed JSON array. Consumers must check completion status.

## Known Limitations

- Correlated subqueries, window functions, PIVOT, Ion literals, and bag literals
  are excluded; consult the conformance fixture skips for tested boundaries.
- Numeric precision is Int64/Float64, without an exact decimal type.
- Grouping and set results have no promised order without `ORDER BY`.
- Non-equality joins can require nested loops; stateful operators can exceed
  available RAM unless a suitable soft budget stops them first.
- Parallelism is selective; use `explain` to inspect planned pipelines and
  `explain --analyze` to measure runtime operator row counts and timings. See
  [the benchmark harness](../scripts/bench_e2e/README.md) for measured thread,
  memory, parsing, and aggregation controls.
