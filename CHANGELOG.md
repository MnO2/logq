# CHANGELOG — PartiQL Implementation Progress

## Unreleased

### Breaking Changes

- **`alb` and `s3` have the fields that AWS added since**:
  - `alb`: `target_port_list`, `target_status_code_list`, `classification`, `classification_reason`, `conn_trace_id`, `transformed_host`, `transformed_uri`, `request_transform_status`, `ip_address`, `target_error_code` and `elb_error_code`. `s3`: `access_point_arn`, `acl_required` and `source_region`. All are text.
  - `SELECT *` returns these columns too, behind the ones of before. They are `NULL` in lines that were written before the field existed.
- **Only what a format writes around a field is removed from it**: `elb`, `alb` and `s3` have `"` around the fields that AWS documents with quotes, and `[` `]` around `time`; `squid` has `[` `]` around a masked `remote_host`. A `'...'` or `[...]` anywhere else, such as in the key of an S3 object, is part of the value now.
- **Rust API**: `ClassicLoadBalancerLogField`, `ApplicationLoadBalancerLogField`, `S3Field` and `SquidLogField` are gone. `logq::execution::datasource::schema_fields_for_format` lists the fields of a format.

### Bug Fixes

- **A quote in a user agent, a referer or a request moved the columns behind it**:
  - AWS does not escape the quotes that a client sends (`"Mozilla/5.0 "Foo" x"`), or writes `\"`. logq took the next one for the end of the field. Every column of `elb`, `alb` and `s3` logs behind it then held a part of the text or the value of another column, without a word. For the request of an S3 log, the query ended with `invalid integer field`, or `--on-error skip` left the line out.
  - The end of such a field is now the quote with which the rest of the line reads as the format says, with the fewest quotes left inside fields. Lines without such quotes give the same results as before, in the same time. A text that imitates all the fields behind it (`" "` in a referer, right before the agent) cannot be told from them, but no field after both is affected.
  - 16 of the 668 lines in `data/AWSELB.log` were read wrongly.
- **The key of an S3 object that starts with `'` or `[` swallowed the rest of its line**: the columns behind it were `NULL`. A key with a `"` inside was cut into two fields.
- **`elb_status_code = 200` returned no rows, without an error**:
  - The status codes of ELB and ALB logs are text, because `-` stands where there was no response. Text is never equal to a number, so `= 200` and `IN (200, 302)` found nothing, `<> 200` found every row, and `>= 500` and `BETWEEN` ended with `Type Mismatch`. `backend_status_code` and `target_status_code` had the same problem.
  - Beside a number that the query writes, such a column now compares as a number, and `-` is `NULL`. This holds for `=`, `<>`, `<`, `<=`, `>`, `>=`, `[NOT] IN`, `[NOT] BETWEEN` and `CASE ... WHEN`, in every clause, and also behind a CTE, a subquery in `FROM`, a set operation or a join.
  - `<> 200` therefore returns fewer rows than before: not those with status 200, nor those with `-`.
  - Queries that compare with text (`= '200'`) or that cast the column have the same plans and results as before, and the columns still print as text. A column of numbers, or the result of a subquery, still needs `cast(nullif(elb_status_code, '-') as int)`.
  - A condition with `NULLIF(column, constant)`, which is how such a comparison is planned, is now pushed below joins and below `GROUP BY` like one with the column.
- **One bad URL or IP address in a log ended the whole query**:
  - `is_private_ip`, `cidr_match`, `host_name`, `host_port` and the eight `url_*` functions failed with `Invalid Arguments` on text that they could not read, such as `-` or an empty field, and `--on-error skip` did not help. They are `NULL` for that row now. A value of another type and a malformed CIDR block are still errors, the latter for every row whose address is not `NULL`.
  - A `request` of an ELB or ALB log that is no request line (`"- http://example.com:80- "`, raw bytes of a TLS handshake, an empty one) ended a query that read the column with `invalid HTTP request field`, or `--on-error skip` left its line out. It is kept as it is now, as text would be: it prints, groups, sorts and joins, and `url_*` are `NULL`. CLF and combined logs already accept such requests.
  - `is_private_ip` and `cidr_match` read text with a port (`10.0.0.1:80`, `[::1]:443`), as they do the `client_and_port` of a load balancer, and the `url_*` functions read a request line that is text (`url_path(request_uri)` of S3 logs). Both were errors.
- **`a, b RIGHT JOIN c` and `a, b FULL JOIN c` returned too few rows**:
  - A `JOIN` binds tighter than a comma, so `FROM a, b RIGHT JOIN c ON b.id = c.id` is `a` with every row of `b RIGHT JOIN c`. logq joined `a` and `b` first. A row of `c` without a match was then returned once, with `NULL` for `a`, and not once for each row of `a`, and counts and sums over it were wrong. The same goes for a comma anywhere before a `RIGHT` or `FULL JOIN`. `CROSS JOIN` is a join like the others and still goes from left to right, as in SQL.
  - `USING` after a comma reads the tables of its own join: `FROM a, b JOIN c USING (id)` was rejected as ambiguous.
  - The `ON` of a `RIGHT` or `FULL JOIN` cannot read a table before the comma, nor can a lateral unnest in it (`FROM a, a.items AS i RIGHT JOIN c ON ...`). Both are errors now that say so. `CROSS JOIN` in the place of the comma gives the result of before.
  - Queries with only `INNER`, `LEFT` and `CROSS` joins beside a comma have the same plan and rows as before, and their `ON` can still read a table before the comma (`joinSpec_cross_assoc` in the Lean model).
- **A damaged temporary file is an error, and no longer a panic or a wrong answer**:
  - A query under `--max-memory` writes what does not fit to a temporary file. If the file system gave back other bytes than were written, without an error, the query took them for values. Zeros, as a lost write leaves them, are a row without columns, an empty text or an empty group: `ORDER BY ... LIMIT`, `GROUP BY`, `count(DISTINCT ...)` and `LEFT`/`FULL JOIN` could panic, and `percentile_disc`, `SELECT DISTINCT *` and `SELECT * ... EXCEPT` could return a wrong result without a word.
  - Every block of these files now has a CRC-32 of its lengths and bytes, which is checked before anything is decoded. The query ends with `temporary sort file: corrupt spill data (checksum)`, or `temporary spill file: ...`, after the rows that come before.
  - Undamaged files give the same results as before. Six queries that spill 400,000 rows need between 1.0% fewer and 0.9% more instructions than without it.

### Testing, Refactoring & Documentation

- **Each fixed format is one table of fields** (`src/execution/datasource/schema_fields.rs`): name, type and delimiter. There were three lists and an enum for each format, which had to agree.
- **Quotes in fields are tested with every text of up to five quotes, spaces, letters and dashes** in the request, the referer and the agent of an S3 line, and with pairs of texts in every version of the ELB and ALB lines (`batch_tokenizer.rs`), and on the row reader, one thread and in parallel (`tests/quoted_fields.rs`).
- **The DuckDB fuzzer joins beside a comma (`scripts/duckdb_diff_fuzz.py`)**: every 16th query mixes commas, `CROSS JOIN` and the other joins, with `ON` and `USING`. No test had a comma before a `RIGHT` or `FULL JOIN`. The other queries of a seed are the same as before.
- **The Lean model has 374 audited theorems** (`Join.joinSpec_cross_assoc`, `Join.rightJoin_cross_assoc_unsound`, `Join.fullJoin_cross_assoc_unsound`): joining from left to right after a comma is the same for an inner and a left join, errors included, and not for a right or a full one.
- **A fuzzer fails one file, transfer or charge of a query on both sides of a boundary (`scripts/fault_boundary_fuzz.py`)**:
  - 90 combinations of an operator (sort, top-N, `GROUP BY`, `DISTINCT`, join, set operation, plain parallel scan), a number at which its strategy changes (row hooks, fan-in, 128 KiB, the exact peak of the query, 2 MiB, the budget of one more worker) and a kind of event (making, writing or reading a temporary file, a charge). Each runs one below, at and one above the number, and the undisturbed run has to show that the strategy changed.
  - After an event that fails, the rows, the error and what the operator did next are held against a contract, and the query runs once more. After every run, with the process still there, no charge, file, worker, waiter or descriptor of the query may be left.
  - `--every-event` fails each event of 23 small queries in every way, `FULL JOIN`, `percentile_disc` and `DISTINCT` aggregates of a whole table among them. Failing cases are saved, run again with `--replay` and made smaller with `--shrink`. `scripts/fault_boundary_mutants.py` puts 20 defects into a copy of the source, and all of them are found.
  - It led to one defect of the engine, the damaged temporary file above. See [verification.md](docs/verification.md#faults-on-both-sides-of-a-boundary-scriptsfault_boundary_fuzzpy).
  - The events come from a probe that the memory tracker of a query carries (`src/execution/probe/`, feature `bench-internals`). It is empty in a default build, which has no switch for faults.
- **`scripts/architecture_harness.py --suite faults`** runs the 23 contracts of this without the fuzzer.

## 0.6.1 - 2026-12-22

### Bug Fixes

- **Long and deeply nested queries no longer overflow the stack on Windows**:
  - The main thread has 1 MiB of stack there. A few hundred `UNION ALL` or chained operators, which the parser accepts (up to 768), ended the program with `thread 'main' has overflowed its stack`. A query is now planned and run on a thread with 64 MiB, which the system backs with memory only where it is used. The same goes for macOS and Linux, where a small `ulimit -s` had this effect.

### Testing, Refactoring & Documentation

- **CI reports every test program that fails (`--no-fail-fast`)**: the tests on Windows stopped at the first one and said nothing about those after it.

## 0.6.0 - 2026-12-21

### Breaking Changes

- **Duplicate table names or aliases in `FROM` / `JOIN` are rejected**:
  - `SELECT count(*) FROM t JOIN t ON t.id = t.id` (and `FROM t, t`, `FROM a x JOIN b x`, `FROM t JOIN (...) AS t`) previously compiled into a cross join against the single alias. Duplicate names/aliases (including `AT` ordinality aliases) now fail with `table name or alias \`...\` is specified more than once; assign distinct aliases to each table`.
- **`json_extract`, `json_extract_scalar`, and `json_size` reject invalid or unsupported JSONPath syntax and support quoted keys**:
  - Quoted member names (`$["x-id"]`, `$['x-id']`, `$."a.b"`, `$.'a.b'`) are now supported. Malformed or unsupported paths (missing leading `$`, `$[*]`, `$.a[-1]`, `$.a[foo]`, `$..a`, trailing `.`, unclosed quotes/brackets) now return an error instead of `NULL`.
- **`round(int, decimals)` preserves `Int64` precision**:
  - Passing an `Int64` value to 2-arg `round` now returns `Int64` (checked for overflow, rounding half away from zero) instead of converting through `Float64`.
- **`HttpRequest` Rust API uses `Cow<'static, str>` for method and version; internal `DataSource::SpooledStdin` added**:
  - `HttpRequest.http_method` and `HttpRequest.http_version` changed from `&'static str` to `std::borrow::Cow<'static, str>` (keeping zero-allocation `Cow::Borrowed` for standard methods and versions while accepting RFC 9110 extension methods such as `PROPFIND`/`PRI` and `HTTP/<digits>[.<digits>]` versions).
  - `DataSource` gained a `#[doc(hidden)]` `SpooledStdin(StdinSpool, String, String)` variant backed by an anonymous unlinked temporary file.
- **Output columns without a name are `_N`, their position in the `SELECT` list counted from 1**:
  - `SELECT id + 1, upper(s)` returns `_1` and `_2`. Scalar projections and `SELECT VALUE [...]` used to count from 0 (`_0`, `_1`), aggregates counted from 1, and a `GROUP BY` expression was numbered by its place in `GROUP BY`. Queries that read `_0`, or a grouped column by its `GROUP BY` position, need the new name or an alias.
- **`HAVING` rejects a column that a group does not have**:
  - `SELECT k, count(*) FROM t GROUP BY k HAVING v > 1`, or a misspelled name, read `v` as `MISSING` in every group: the query returned no rows, or every group for `v IS NULL`. It is now an error, as in SQL: ``HAVING `v` must name an output column or a GROUP BY key, or be inside an aggregate``.
- **A grouped `SELECT DISTINCT` sorts only by what it returns**:
  - `SELECT DISTINCT k FROM t GROUP BY k, v ORDER BY count(*)` returned the same `k` several times, because `DISTINCT` compared the count too. One `k` stands for several groups there, so the query has no defined order; it is now an error, as in PostgreSQL and as it was without `GROUP BY`. The same goes for an unreturned key inside an expression that has the name of an output column (`SELECT DISTINCT count(*) AS id ... GROUP BY id ORDER BY id + 0`), which was read as that column.
  - A query that returns every `GROUP BY` key can still sort by any key or aggregate (`SELECT DISTINCT k FROM t GROUP BY k ORDER BY count(*)`). Its rows are distinct already, so `DISTINCT` is dropped from the plan (`dedup_groups_of_returned_keys` in the Lean model).

- **What `GROUP BY p` means depends on the item called `p` only**:
  - `SELECT z AS p, count(*) FROM t GROUP BY p, z` grouped by the item, and by the input's `p` once anything else in the query read a column of that name. `WHERE p > 0`, a join condition, `max(p)` or another item changed the groups without an error that way, or got the query rejected: a condition that every row passes gave three groups instead of two.
  - `GROUP BY p` now means the item called `p`, unless an item of that name reads the input's `p` itself (`SELECT p + 1 AS p ... GROUP BY p` groups by the input's `p`, as before and as in SQL), or the format has a column `p` (ELB, `--format-file` and so on, as before).
  - A query that relied on another item to mean the input's column has to say so: in `SELECT id + 1 AS v, v AS w ... GROUP BY id + 1, v` the last `v` is `id + 1` now, and `t.v` is the input's. This differs from DuckDB, which knows the columns of a file and always takes the input's first.
  - `GROUP BY 2` is the item at that position, whatever the names in it are called elsewhere. An item that reads the `GROUP AS` variable is no key.

### Bug Fixes

- **Releases have binaries again (`dist-workspace.toml`)**:
  - 0.4.0 and 0.5.0 reached crates.io only. GitHub no longer runs `macos-14`, on which the Apple Silicon build was to run, and a build without a runner cancels the release, so the installers of the README still gave 0.3.0. That build now asks for `macos-15`.
- **A runtime error marks the operation that failed**:
  - `SELECT CAST(s AS INT) AS z FROM t WHERE CAST(u AS INT) <> 0` marked the first `CAST` where the second one failed. The plan kept no positions, so the message looked for its place in the text of the query and took the first operation of the kind. The same went for the second of two `abs(...)`, `+`, `*`, `SUM` or scalar subqueries. A comparison, `LIKE` or `BETWEEN` that failed was marked at whatever `CAST` or operator the query had, or at `SELECT`.
  - Every operation carries the place where the query writes it, from the parser to the error. Calls, `CAST`, operators, comparisons, `LIKE`, `BETWEEN`, `SUM`, `AVG`, `approx_percentile`, scalar subqueries and `IN (SELECT ...)` are marked where they stand, alike on the row, batch and parallel pipelines. Of two aggregates that fail, the one that fails in the earlier row is marked.
  - Messages, rows and plans are the same as before.
  - Rust API: the variants of `syntax::ast::Expression` for these operations have a last field `Position`, and `ExpressionError` and `AggregateError` have a variant `At`. `ExpressionError::cause` looks through it.
- **A `GROUP BY` key has every alias that `SELECT` gives it**:
  - `SELECT id AS a, id AS p, p + 1 AS r FROM t GROUP BY id, o.p` returned `o.p + 1` as `r` without an error, and `id + 1` once `p` stood before `a`. `SELECT id AS a, id AS z, z + 1 AS r FROM t GROUP BY id` was rejected, and accepted with `z` first. The planner kept one alias for each key, the first in the list; another one was unknown to the other items, or was taken for the name that the path of another key ends in. Every alias now names its key, wherever the items stand, also where `GROUP BY` names one of the items (`GROUP BY a`) or spells the key differently (`it.id`, `UPPER(s)`).
  - An alias means what its item returns. `SELECT v AS w, w + 1 AS r FROM t GROUP BY k + 1 AS v` was rejected and is `k + 2`. After `GROUP BY u AS w, w AS u`, the item `u AS m` is the input's `w`, and `m.f` read the input's `u`; it now reads `w.f`.
  - Unchanged: a name that `GROUP BY ... AS` or `GROUP AS` gives comes first, an alias before the name that a path ends in, and one alias that two items give to two keys means the first of them in `GROUP BY`. Only a key has aliases that other items can read: an alias of an expression, of an aggregate or of another alias is still an error there.
- **An error ends a query whose `stdin` pipe stays open**:
  - `tail -f app.log | logq query ... "SELECT v, count(*) FROM it GROUP BY v"` with several threads knew of a malformed line or a type error, and then hung until somebody closed the pipe: ending the scan waited for the thread that reads, and that thread for the next byte. Streaming, aggregation, `DISTINCT`, top-N and `ORDER BY` were affected, and so were named pipes. The reading thread now leaves what it holds where whoever stops the scan can take it, so workers end and memory comes back at once. An error in the part of the input that does not fill a chunk yet is still reported only when the chunk is full or the pipe ends.
- **`GROUP AS` collects the rows of the input**:
  - `SELECT id AS x, g FROM t GROUP BY id GROUP AS g` returned rows with an extra field `x`, and replaced the row's own `x`. Every key and aggregate argument that the planner computes beside the rows got into them (`sum(v + 1)` as `_3`, `max(o.p)` as `p`). These columns are now kept out of band.
  - With `GROUP AS g`, `g` is the group in every clause, also beside a key that is selected as `g` or whose path ends in `g` (`GROUP BY o.g GROUP AS g`). `HAVING` read it so; `SELECT` read the key or the group, depending on the order of its items.
- **An unknown column in `GROUP BY` is an error on fixed formats wherever it is selected**:
  - `SELECT count(*), foo FROM elb GROUP BY foo` returned `foo` as `NULL`, though `SELECT foo, count(*)` was an error: the planner had given the key a name and then took that name for one of the query's.
- **Join regressions, spill reliability, and `stdin` / `GROUP BY` / `DISTINCT` streaming**:
  - Eliminated the `O(N * M)` blowup on `HashJoin` when join keys contain `NULL`/`MISSING` alongside fallible residuals (such as `a.x >= b.x`, arithmetic `a.x + 1 >= b.x`, and casts) across batch, Grace spill, and row pipelines (`HashJoinStream`) while preserving `UNKNOWN AND err` semantics: unified `ValueSummary` (type masks + exact `i64` interval bounds) skips absent-key error scans whenever the residual is provably error-free for the observed domains, `Constant(false)` short-circuits before fallible conjuncts, Grace Hash Join absent-key scans chunk row buffers and break on the error cutoff, and `build_tables` reserves spill headroom across the narrow left-build memory window.
  - Eliminated the streaming-join/set-op slowdown when `stdin` is queried with `LIMIT` and a spilled right side under `--max-memory` (including CSV `stdin` and `--on-error skip`): right spill records are length-prefixed so non-matching rows skip decoding, non-blocking buffered left batches grow exponentially (1..=4096) only when a complete non-blocking record is already buffered (never blocking an open pipe on partial or malformed trailing input), and spilled partitions reuse a bounded LRU cache without reopening oversized partitions.
  - Unbudgeted `HashJoin` builds (no `--max-memory`) that exceed the 512 MiB default ceiling now spill to Grace Hash Join instead of failing with `query exceeded memory budget`, keeping the unbudgeted dense append fast path when below the ceiling.
  - Bare nested paths on the right side of a join (such as `SELECT o.q FROM b JOIN a ...`, including `LEFT JOIN` and root-level shadowing) no longer resolve to `NULL` due to `\0leaf\0` stripping and asymmetric leaf flattening.
  - `columnar_top_n`, `columnar_sort`, and `batch_orderby` now build `TypedColumn::Mixed` validity bitmaps via `TypedColumn::mixed_from_values` (with defense-in-depth `all_present` scanning) so `NULL` join keys from `ORDER BY ... LIMIT` subqueries/CTEs no longer match `0` or `""`.
  - Multi-read `stdin` spooling now uses an anonymous `tempfile::tempfile()` with positional reads (`pread`/`seek_read`) instead of a named `logq-stdin-*` file, so SIGINT/SIGTERM/SIGHUP never leaves raw log data in the temp directory.
  - Row-pipeline `GroupByStream` now supports external grouped and ungrouped spill under `--max-memory` (preserving first-occurrence order).
  - Staged `ErrorTracker` around speculative eager join builds so `--on-error skip` does not double-count skipped lines on fallback/retry, and guarded row-reader UTF-8 BOM stripping to `line_number == 1` so mid-file BOMs after skipped invalid UTF-8 lines are not stripped.
  - Parallel `SELECT DISTINCT` preserves and emits valid distinct rows strictly preceding a malformed input line before returning the error, matching sequential execution.
- **Planner, parser, `CASE`, functions, aggregates, and casts**:
  - `LIMIT 0` in batch execution retains statically known output column names so `UNION ALL` right branches keep their columns and `FULL JOIN` does not panic.
  - `SELECT u.* ... ORDER BY k` on joins no longer falls back to another table's `k` when `u.k` is missing.
  - `GROUP AS g` binds `Aggregate::GroupAs(Named::Star)`, preserves original input rows without injecting missing keys or `g: null`, and omits `Value::Missing` entries during `RecordCapture`.
  - `NULL` and `MISSING` literals are accepted in boolean positions (`WHERE`, `ON`, `HAVING`, `CASE`, `AND`/`OR`/`NOT`) and treated as error-free three-valued `UNKNOWN` (not two-valued).
  - Multi-branch simple `CASE` with non-leaf operands lowers to `Expression::SimpleCase` instead of duplicating the operand per `WHEN`, keeping nested `CASE` linear and evaluating the operand once.
  - `percentile_disc` and `approx_percentile` accept arbitrary expressions in `WITHIN GROUP (ORDER BY expr [ASC|DESC])`, and `discrete_percentile_index` computes exact decimal `ceil(len * p)` in `u128` (so e.g. `25 * 0.28 = 7`, not `8`).
  - Left-factored `(expr)` / `(query)` and `IN (...)` parsing so nested `IN ((SELECT ...), 1)` runs in linear time, bounded `WITH` chains with `ChainGuard`, and enforced `MAX_PLAN_DEPTH = 512` (with iterative `node_count_capped` / `depth_capped`) so thousands of chained CTEs fail cleanly instead of overflowing the stack.
  - `MIN` and `MAX` compare `Host` and `HttpRequest` values via their string representation to match `ORDER BY` (and `Array`/`Object` continue to tie as in `ORDER BY`).
  - `round` divides/multiplies by `10^(-d)` for negative float decimals (avoiding `1e-5` rounding drift) and uses exact `i128` rounding for `Int64`.
  - `url_port` returns explicit default ports (`:80`, `:443`), `url_path` / `url_path_segments` / `url_path_bucket` keep leading-`/` relative paths (`//wp-login.php`, `///etc/passwd`) and dot-segments (`/static/../../etc/passwd`) verbatim without `Url::join` normalization, `url_host` strips IPv6 brackets, and `host.rs` strips brackets on `Host` and IP arguments.
  - `json_extract` and `json_extract_scalar` navigate raw validated JSON slices (last-key-wins on duplicate keys) so integers wider than 64 bits are preserved verbatim.
  - `array_join` formats nested `Array` and `Object` elements as JSON instead of `"array"` / `"object"`.
  - `CAST` and `try_cast` support converting `DateTime`, `Host`, and `HttpRequest` to `VARCHAR`; `time_bucket` accepts singular and plural unit names for any count; `now()` is pinned to a single UTC timestamp at query execution start across all rows and subqueries (while keeping `Volatility::Volatile`).
  - Updated `docs/functions.md` (`regexp_replace` capture expansion, `now()` pinning, `url_port`, `json_*` JSONPath subset, `typeof` returning `'integer'`) and `README.md` (naive `datetime:` UTC default).
- **CSV, tokenizer, log formats, diagnostics, threads, table output, and clippy**:
  - Chunked CSV framing (`read_csv_chunk`) tracks `AfterClosingQuoteCr` and `SkipToNewline` to match `CsvRecordReader` + `discard_to_newline` under `--on-error skip` after malformed quotes.
  - Fixed-format tokenizer treats `[...]` as a bracketed token only when `]` is followed by EOF or ASCII whitespace, so IPv6 endpoints like `[::1]:443` stay intact without shifting subsequent columns.
  - `clf` and `combined` accept TLS probes, single-word requests (`"GET"`), empty/dash/trailing-space requests without failing the query; fixed-format `request` parsing treats `"-"` and `"- - -"` (ELB TCP/SSL listeners) as `NULL`, allows spaces inside URLs via `rsplit_once`, and accepts RFC 9110 extension methods and `HTTP/<major>[.<minor>]` versions.
  - User-defined `--format-file` `datetime:` formats without timezone specifiers parse as naive UTC timestamps (while offset-bearing formats such as `clf`/`combined` still require offsets), and both row and batch regex readers report the underlying `RegexFormatError` detail identically.
  - Fixed UTF-8 char-boundary panic in `diagnostics::subquery_offset` when queries contain non-ASCII text before a failing scalar subquery, and clamped `diagnostic::render` offsets to a char boundary.
  - Clamped `resolve_threads` to `MAX_THREADS = 1024` (reused in `pipeline/source.rs` and `parallel.rs`) and switched worker-count multipliers to `saturating_mul` so extreme `--threads` values such as `usize::MAX` do not panic or overflow.
  - `--output table` renders a single `(empty)` column with `{}` cells when a query returns column-less rows (such as `{}`) instead of printing nothing.
  - Resolved Rust/clippy 1.100.1 warnings in `batch_hash_join/grace_spill.rs`, `stream/group_by.rs`, and `tests/lean_differential.rs`.
- **Function volatility, `DISTINCT` argument matching, and JSON integer exactness**:
  - Added `Volatility` (`Immutable` / `Volatile`) metadata to `FunctionRegistry` (`register` defaults to `Volatile` for custom UDFs; `register_with_volatility` opts pure UDFs into `Immutable`; `rand`, `random`, `shuffle`, and `now` are marked `Volatile`). The planner no longer deduplicates volatile aggregates (such as `SELECT sum(random()) + 0 AS a, sum(random()) + 0 AS b FROM it`), `HAVING`/`ORDER BY` volatile aggregates, `SELECT DISTINCT ... ORDER BY` volatile expressions, or `ORDER BY` hidden/reused volatile expressions.
  - `same_expression` compares `FuncCall` and `DistinctFuncCall` argument lists directly (including `SelectExpression::Star` and aliases) instead of skipping stars via `for_each_child`, so `SELECT DISTINCT count(*) AS n ... ORDER BY count()` and `SELECT DISTINCT upper('a') AS r ... ORDER BY upper('a', *)` are rejected rather than matching `count(*)` / `upper('a')`.
  - `json_array_contains` compares raw JSON integer tokens outside `i64`/`u64` (such as `-9223372036854775809` against `-9223372036854775808` and `18446744073709551617` against `18446744073709551616.0`) with exact precision instead of matching through lossy `f64` rounding, matching `json_tokenizer`'s integer-vs-float token distinction.
  - Documented the dynamic-wildcard `UNION ALL` open-pipe caveat in `README.md` (pairing a known-width branch with a dynamic `SELECT *` branch waits for EOF or a differing schema unless explicit columns are projected), and updated `docs/functions.md` entries for `position`, `split_part`, `slice`, `element_at`, `map_entries`, `map_from_entries`, and `json_parse` to match their tested implementations.
- **Multi-table `JOIN` and self-named alias scoping**:
  - In multi-table `JOIN` queries, qualified (`t.id`, `u.id`) and bare (`id`) columns remain distinct across `SELECT`, `GROUP BY`, `HAVING`, `ORDER BY`, and `SELECT DISTINCT`, independent of `SELECT` column order.
  - On an unaliased single table (`FROM it`), `it` acts strictly as a qualifier (`it.col`, `it.*`), so bare `it` remains a plain column lookup regardless of whether `it.col` appears elsewhere in the query; explicit aliases (`FROM it AS t`) and multi-table `FROM` clauses keep whole-row fallback.
  - On an explicitly aliased single table (`FROM it AS t`), `GROUP BY` keeps bare whole-row alias `t` distinct from column `t.t` (for example `SELECT t AS obj, t.t AS prop FROM it t GROUP BY t, t.t` in either order, and rejects selecting `t` when only `t.t` is grouped).
- **`JOIN ... USING`, `HashJoin` residuals, and `stdin` `LIMIT` responsiveness**:
  - `JOIN ... USING (col)` rejects ambiguous multi-table left inputs (instead of picking an alias alphabetically with `COALESCE`) and rejects duplicate table names or aliases appearing on both sides (such as `it JOIN it USING (id)`), while preserving chained `USING` clauses in `FROM` order.
  - Explicit `JOIN ... ON` and final-table comma joins with potentially failing residuals (such as `ON a.id = d.id AND a.v >= d.v`) stay on `HashJoin` (and Grace Hash Join spill under `--max-memory`) with no overhead when join keys contain no `NULL`/`MISSING` values, while still preserving three-valued `UNKNOWN AND err` errors, `FALSE AND err` short-circuiting, and `LIMIT` error ordering whenever absent keys occur. (Note: `lean/Logq/Join.lean`'s `joinRowSpec` still models equi-key filtering ahead of residual evaluation.)
  - Prefix `LIMIT` over `UNION`, `INTERSECT [ALL]`, `EXCEPT [ALL]`, and joins (including derived-table probe sides and spilled right inputs under `--max-memory`) exits immediately on an open `stdin` pipe once satisfied instead of waiting for EOF (except when a dynamic `SELECT *` set-operation branch must first confirm schema homogeneity for positional renaming; project explicit columns when streaming), and `explain` reports the same `row` vs `batch` pipeline as `explain --analyze`.
- **Mixed-width `UNION ALL`, set operations, subqueries, and CSV/table alignment**:
  - Heterogeneous or mixed-width `UNION ALL` inputs feeding `JOIN` (either build or probe side), aliased derived tables/CTEs (such as `SELECT sum(id), sum(u.id) FROM (...) u`), `ORDER BY`, or wildcard projections (`SELECT *`) fall back to row execution instead of panicking or producing mismatched rows/aggregates in batch mode.
  - CSV output (both with and without `--header`) aligns columns across mixed-width or reordered `UNION ALL` results instead of emitting ragged rows against the left branch's header; table output also avoids seeding columns from an empty left branch.
  - Set operations (`UNION`, `INTERSECT`, `EXCEPT`, and `ALL` variants) preserve duplicate/implicit-duplicate positional columns on both branches until finalization, isolate heterogeneous JSONL from positional renaming without depending on input order or `LIMIT`/`OFFSET` pushdown, propagate known schemas and symmetric parenthesization-independent arity constraints across derived tables and CTEs, preserve positional alignment on uniform prefixes before a late runtime error, keep internal slot and sort-key metadata out of user column space (including `\u0000` keys), cap dynamic schema-probe memory at 2 MiB with automatic spill, support external spill on row `INTERSECT`/`EXCEPT`, reserve merge headroom across spillable operators, and release exhausted `UNION` branches eagerly.
  - Scalar and `IN`/`NOT IN` subqueries reject mixed-width and duplicate-alias set operations (including derived-star `UNION ALL` branches and 0-field `{}` rows) consistently across batch and row execution, while keeping 0-row scalar subqueries `NULL`.
- **`ORDER BY` alias fallback, `SELECT VALUE` naming, fixed-format validation, and `EXPLAIN --analyze`**:
  - On dynamic schemas, `ORDER BY` paths and expressions (including `z[0]` and `z.n`, and across plain, `*`, and `t.*` projections) check whether the raw input root attribute is present (`IS NOT MISSING`, including `null`, `[]`, and `{}`) before falling back to a `SELECT` alias, without being suppressed by unrelated `WHERE` mentions such as `WHERE true OR z = 0`. Array-indexed alias paths (`z[0]`) also work under `SELECT DISTINCT` and `GROUP BY`.
  - Fixed-format column validation (`elb`, `alb`, `s3`, `squid`) checks only the table(s) referenced by the current `SELECT` block (including inside subqueries and `UNION` branches) so registering an unrelated `--table` no longer suppresses unknown-column errors.
  - `SELECT VALUE [...]` element naming avoids colliding implicit `_N` names with explicit column names (`SELECT VALUE [id + 1, _1]` produces `__1` and `_1`).
  - `explain --analyze` retains both sides (including lazily opened `UNION ALL` branches) of batch/row/spilled/left-built joins and set filters, as well as sorts and scans beneath `SELECT *` set-operation branches, without reporting unexecuted `LIMIT 0` scans.
  - Wide simple projections and wide `SELECT` lists with `ORDER BY` now scale linearly in column count during execution and planning instead of quadratically, and JSON path navigation borrows values without cloning intermediate segments.
- **`GROUP BY` expression case and single-table qualifiers preserve output column names and `SELECT` aliases**:
  - `SELECT UPPER(s), count(*) FROM it GROUP BY upper(s) AS t` (and `SELECT upper(it.s), ...`) previously named the column `_1` instead of `t`, causing outer derived-table queries (`SELECT sub.t FROM (...) AS sub`) to read `NULL`, and `SELECT g AS key0, count(*) FROM b GROUP BY b.g` panicked in debug builds or dropped `AS key0` in release. `select_names.rs`, `resolve_ast_group_keys`, `resolve_group_by_keys`, and `matching_group_by_var` now all match single-table qualifiers and case-insensitive function names consistently.
- **`SELECT DISTINCT` with `*` or `t.*` binds trailing overriding expressions in `ORDER BY`**:
  - `SELECT DISTINCT *, 0-id AS id FROM it ORDER BY 0-id LIMIT 1` (and `t.*`) previously skipped `DistinctBinder` whenever a star appeared and negated `id` twice, reversing Top-N order. Columns written after the last star are now tracked in `written_columns` (while columns before a star remain unassumed so `SELECT DISTINCT upper(s) AS s, *` still evaluates on the star's raw column).
- **Nested object and array paths into `GROUP BY` keys in `ORDER BY` no longer depend on `SELECT` column order**:
  - `SELECT o AS z, count(*) AS n FROM it GROUP BY o ORDER BY o.p` (and `a[0]`, unselected keys, aggregate-shadowed keys, and `SELECT DISTINCT`) previously failed on the natural `GroupBy` layout while succeeding when column order was reversed. `order_by::resolve_with_aliases`, `rewrite_order_group_keys`, `DistinctBinder`, and `post_select.rs` now preserve nested object/array paths consistently regardless of column order.
- **Sparse wide CSV results no longer over-allocate or underestimate `RowBuffer` memory**:
  - `RecordColumns::csv_cells` now allocates for the current record's field count and grows on demand instead of pre-allocating full schema width for every sparse row, and `RowBuffer<T: BufferedRow>` now accounts for each row's memory directly including `Vec::capacity()` and `String::capacity()`.
- **Queries over CSV, `.gz`, `.zst` or stdin input no longer hang now and then**: scan workers each took a chunk of the input and then waited for its place in the output order, while the consumer woke one of them per chunk it emitted. When that was not the worker that was due, the due one slept on and the query never ended: about once in 6,000 runs of an `ORDER BY` with 12 threads at `--max-memory 8MiB` on macOS, since 0.4.0. A worker now keeps the next one from taking a chunk until its own is inside the window, so only the worker that is due waits.
- **A grouped column keeps its name if another `GROUP BY` key ends in the same one**:
  - `SELECT b.id, count(*) FROM t GROUP BY a.id, b.id` returned the column as `__logq_gk_1`, its name inside the grouping. A query around it read `id` as `NULL`, and `ORDER BY id` and `HAVING id > 1` read `a.id`. The column is now `id`, as without `GROUP BY`.
  - `SELECT a.id, b.id, count(*) FROM t GROUP BY a.id, b.id` now returns one column `id`, the last one, as `SELECT a.id, b.id FROM t` does, instead of `id` and `__logq_gk_1`. With an alias (`a.id AS a_id`) both are returned. Without one, `HAVING` and `ORDER BY` can still use `a.id`; only `SELECT DISTINCT` rejects `ORDER BY a.id`, as it does without `GROUP BY`.
  - A position in `ORDER BY` means the column that stands there, even if a later one has its name (under `DISTINCT` only the later one is left to sort by): `SELECT count(*) AS n, sum(v) AS n ... GROUP BY k ORDER BY 1` sorted by the sum. An aggregate whose alias is also the last name of a later path was confused with that path: `SELECT sum(v) AS p, o.p ... GROUP BY o ORDER BY sum(v)` sorted by `o.p`.
- **`HAVING` reads the columns that it names**. These queries returned the wrong groups without an error, or failed with `Type Mismatch`:
  - An aggregate whose output column is called like a key was mistaken for the key: `SELECT id AS x, count(*) AS id ... GROUP BY id HAVING count(*) >= 2` filtered on `id >= 2`.
  - A key was confused with another column of the same name: in `SELECT id + 1 AS v, v AS w ... GROUP BY id + 1, v HAVING v = 5`, `v` was `id + 1`, and in `SELECT o.p AS q, count(*) AS p ... GROUP BY o.p HAVING p > 2`, `p` was `o.p`. A name is now a `GROUP BY` key first and an output column second, and a name that several output columns have is the last one.
  - An expression was not found among the keys if its function names were in another case or its columns came with the table: `GROUP BY upper(s) HAVING UPPER(s) = 'B'` returned nothing. `SELECT` and `ORDER BY` rejected such expressions and now accept them too. An element of a key was not found either if the key was returned under another name (`SELECT items AS x ... GROUP BY items HAVING items[0] = 1`).
  - The `GROUP AS` variable had to be selected: `GROUP BY k GROUP AS g HAVING cardinality(g) > 2` returned nothing otherwise.
- **`SELECT DISTINCT` sorts by the expressions that it returns**:
  - `SELECT DISTINCT 0 - id AS id FROM t GROUP BY id ORDER BY 0 - id` returned the reverse order, because it negated the output column again. Without `GROUP BY` the same happened to a larger expression (`ORDER BY (0 - id) * 2`), and to an input column that is returned under another name (`SELECT DISTINCT id AS v, v AS w FROM t ORDER BY v + 0` sorted by `id`).
  - `SELECT DISTINCT lower(k) ... GROUP BY k ORDER BY lower(k)` was rejected. An expression of the `SELECT` list is now accepted alone or inside a larger one, whatever the case of its function names and with or without the table before its columns.
- **Grouped queries with ambiguous column names return the right columns**:
  - `SELECT id + 1 AS v, v AS w, count(*) * 2 FROM t GROUP BY id + 1, v` returned `id + 1` as `w` too, because `v` was taken for the first key.
  - `SELECT DISTINCT k AS a, count(*) AS a ... GROUP BY k` compared the overwritten `a` on all pipelines but the row pipeline, and `EXCEPT` and `INTERSECT` did too. A key that is overwritten this way can still be used in `ORDER BY`.
- **`ORDER BY` accepts the expressions of `GROUP BY`**:
  - `SELECT upper(s), count(*) FROM t GROUP BY upper(s) ORDER BY upper(s)` was rejected with `ORDER BY s must name an output column or a GROUP BY key`, because each column of the expression was looked up by itself. An expression that `GROUP BY` names now reads its key, as in DuckDB and PostgreSQL, alone or inside a larger one (`ORDER BY upper(s) || 'x'`). Except under `DISTINCT`, it need not be selected (`having::rewrite_order_group_keys`).
  - Inside an `ORDER BY` expression, a `GROUP BY` key comes before an output column of the same name. `SELECT 0 - id AS id ... GROUP BY 0 - id ORDER BY 0 - id` returned the reverse order, because it negated the output column again, and `SELECT id AS x, sum(v) AS id ... GROUP BY id ORDER BY 0 - id` sorted by the sum. A name that stands alone is still the output column.
- **`--output table`, the default, no longer fails on large results**: once the formatted rows passed 16 MiB (or half of `--max-memory`) they were spilled with a type tag that the reader did not expect, and the query ended in `corrupt spill data (length)` without printing a row.
- **`--output csv` without `--header` no longer writes values into the wrong column**:
  - For a result whose columns come from the data (`SELECT *` over JSON, `t.*`), each row was written in the order of its own record: `{"a":1,"b":2}` and `{"b":3,"a":4}` came out as `1,2` and `3,4`, and `{"a":1,"b":2}` and `{"a":3,"c":4}` put `c` under `b`. A record with fewer or more fields ended the output with `found record with 1 fields, but the previous record has 2 fields`, after the rows before it. The rows now have one field per column of the result, in the order the names first appear, as they have with `--header`, which only adds the line of names.
  - Such a result is written once its last row is read, since any row can add a column: rows past 16 MiB (half of `--max-memory`) wait in a temporary file, a 1 GB `SELECT *` takes 10 s where it took 7 s, and a query that fails writes none of its rows, as with `--header` and in a table. A result whose columns the query names (`SELECT a, b`) is streamed as before.
  - With `--header`, rows without any field (`{}`) were left out when no row of the result had one; each is one empty field (`""`), as without it.
- **`--output table` stays aligned with CJK text, full-width forms and emoji**: cells are padded by the terminal columns their text takes instead of its number of characters (new dependency: `unicode-width`, which has none of its own).
- **`--output table` shows control characters instead of sending them to the terminal**: a tab, a carriage return or an escape sequence inside a value was written as it is and counted as one column, so the borders after it were out of line, and a log line could recolour or overwrite the rest of the table. They are shown as JSON writes them inside a string (`\t`, `\r`, `\u001b`), in cells and in column names, also where an object or array is shown and serde_json leaves one in (`\u007f`). A line feed still starts a new line of the cell.
- **Errors name the function and the input that caused them**:
  - A function or operator that rejects its arguments is shown with the failing row's values, and the caret is under its call: `Invalid Arguments: regexp_like('x', '(')`, `Invalid Arguments: 'x' + 1`. The caret used to be under the `select` in column 1 unless the query held a `cast` or an operator. Every pipeline reports the same text.
  - A grouped query that calls an unknown function, or one with the wrong number of arguments, says so instead of `Group By statement mismatch`.
  - A JSONL line that is JSON but not an object, such as `[1,2]`, is `expected a JSON object, found an array` instead of `invalid JSON input`.
- **`substring` with a start of zero or less follows DuckDB**: the window opens where `start` says and keeps its part inside the string, so `substring('hello', 0, 2)` is `h` (was `he`), and a negative `start` counts from the end, so `substring('hello', -3, 2)` is `ll` and `substring('hello', -3)` is `llo`. Both pipelines share the rule (`substring_window`).
- **`LIMIT` and `OFFSET` count rows in 64 bits**: values from 2^32 up to 18446744073709551615 were rejected as `unexpected input`. A larger value is still an error, and `OFFSET` now has a hint like `LIMIT`.
- **Unnamed `SELECT` columns no longer overwrite each other**:
  - `SELECT count(*), id + 1 FROM t GROUP BY id + 1` named both columns `_1` and returned only one. The same happened to `count(*) + 1` beside a grouped expression, to a grouped expression selected twice, and to an unnamed column beside an alias such as `AS _2`. Every item now gets its own name before planning (`src/logical/parser/select_names.rs`); a written alias keeps its name and the unnamed column beside it becomes `__2`.
- **`--max-memory` no longer fails a Top-N, join or aggregation because more workers were admitted**:
  - A computed column (which a sort key inside a projected object is, as in `SELECT id, o ... ORDER BY o.k LIMIT 50`) made every scan worker reserve its whole output batch with no way to wait or spill. With 12 threads such queries failed at budgets from 512 KiB to several MiB that one thread managed, at random near the limit; `GROUP BY` over computed or whole-object inputs (`first(o)`) failed the same way. Projections in workers are now accounted for by the sink that holds their batches, which waits or spills.
  - The batch a parallel scan or join owes next passes to the operators above it when it does not fit beside what they keep, as it always did on one thread. `LIMIT` past 16,384 rows over sparse JSON failed on nearly every run at 2 and 3 MiB with several threads, and now and then at 4 MiB, while the operator above still held the batch before; a join whose tables left less room than one output batch failed every time.
  - Compressed, CSV and stdin input no longer fails when the operators above, such as a join's tables, leave less of the budget than one chunk of input, or when one record is larger than the budget. The reader used to wait two seconds for room and then fail the query; it now reads on with one chunk at a time, as one thread does.
  - On one thread, a computed batch wider than the budget (long strings, nested objects) passes to the operators above it, which spill, instead of failing the query. The former `384 KiB` floor for Top-N over nested sort keys is gone: every budget from `128 KiB` works.
  - The rows a Top-N kept are emitted without reserving room for a second copy of them as columns. A result that just fit its heap used to fail (NULL-heavy rows, `LIMIT 6000` at `4 MiB`), while smaller budgets spilled and succeeded.

### Performance

- **Joins without an equality (`FROM a, b WHERE a.k < b.k`, `LEFT JOIN b ON a.k < b.k`) no longer copy every pair of rows**:
  - Each pair of rows was merged into a new one before its condition was tested. 90,000 pairs of rows with 12 fields that did not match allocated 440 MB. A pair is now tested in place and merged only if it passes.
  - `FROM a, b WHERE a.v = 3 AND b.v = 4` tested the condition on every pair. Conditions on one table now filter that table below a cross join, by the rules that `HashJoin` has: only where no error can be hidden. A condition on one table that can fail (`a.v > 3`), and so has to stay, is evaluated once for each row instead of once for each pair. This holds for `ON` of outer joins too.
  - Two tables of 20,000 rows with `a.v = 3 AND b.v = 4` took more than a minute and take 0.05 s, with `a.v > 98 AND b.v < 1` 2.8 s. Of two tables of 3,000 rows, `a.k < b.k` returned half of the pairs in 15.7 s and does in 9 s, most of it for the 4.5 million rows that it returns.
  - The filter that a condition like `a.v = 3 AND a.k < b.k` puts below a join was put there twice.

### Testing, Refactoring & Documentation

- **Clippy is clean on x86-64 again**: `LikeShape` (`src/execution/batch_predicate.rs`) has a variant that is large there only, which the lint of an Apple Silicon machine does not show.
- **Fuzzer for the errors of optimized queries (`scripts/optimizer_error_fuzz.py`)**:
  - Random queries, about half of which fail, run with and without the three rules that push down `LIMIT`, `HAVING` and join conditions. Each run is held against an answer worked out from the input lines: the rows before the error, which error comes first, and where. So it also sees what a comparison with another build cannot: both wrong alike. It reads from the trace and from the plan that each rule rewrote what it has to, and nothing else.
  - `examples/optimizer_rules.rs` (feature `bench-internals`) plans one query with chosen rules (`src/logical/pushdowns.rs`). The rules are part of the query, its subqueries and branches; the program has no switch for them, and its plans are the same as before.
  - Failing cases are saved, run again with `--replay` and made smaller with `--shrink`. `scripts/optimizer_error_mutants.py` puts 16 defects into a copy of the source, and all of them are found.
  - No defect in the three rules: 1,200 runs of seeds 42 and 137, 468 with all eight masks, and 29,840 of other seeds. One defect elsewhere: of two `CAST`s in a query the error marked the first, also where the second one failed. It is fixed (see above).
  - CI runs 113 cases (834 runs, 3 to 10 s) after the tests, without another build. `scripts/architecture_harness.py` has a suite `optimizer` of 8 tests, and `positions` of 5.
  - `scripts/fuzz_common.py` has what this fuzzer and `metamorphic_fuzz.py` share.
- **Metamorphic fuzzer for grouped queries (`scripts/metamorphic_fuzz.py`)**:
  - Random pairs of equivalent queries (another order of the `SELECT` list or of the keys, one more alias of a key, another table alias, qualified paths), each checked against an answer that is worked out from the input rows. So it sees what comparing pipelines or the two queries cannot: both wrong alike. Python 3.9 and a logq binary are enough.
  - A pair depends on its seed and index only. Failing pairs are saved with their rows, queries, answers and output, run again with `--replay`, and made smaller with `--shrink`, which keeps the way in which they fail.
  - On the revision before the fix of the `GROUP BY` aliases (see above), 50 of the 100 pairs of seed 42 fail, with wrong values and with rejections, all from that one defect. They pass now, as do 2,800 pairs of other seeds.
  - CI runs the 100 pairs on one pipeline (200 queries, a few seconds) and keeps the failing ones as a build artifact.
- **Name binding has one owner (`src/logical/binding/`)**:
  - Planner passes rewrote the query and looked the rewritten names up again. GROUP BY keys were resolved and named twice, the output columns of a block were derived in eight places, and HAVING, DISTINCT and ORDER BY each had a copy of the rules for repeated names. `Projection` now identifies the columns of a SELECT list by position and alone decides what a name or a position means. `GroupedSelect` binds a grouped block once, by one table of where each clause looks (`Clause::tiers`), and bound expressions are not looked up again. Every grouped block is planned as grouping, `HAVING` and projection, without the projection where it would change nothing. Replaces `having/{mod,compound,distinct_order}.rs`, `order_by.rs` and the second key resolver in `parser/group_by.rs`.
  - A query with two planning errors can report the other one than before. `HAVING` comes before `ORDER BY`.
  - Two SELECT items that are the same expression return the same value under any alias: in `SELECT x, x AS o ... GROUP BY k + 1 AS x, o`, where `GROUP BY o` means the item called `o`, the second column returned the other key.
- **The progress of parallel scans has one set of rules (`src/execution/pipeline/{progress,feed}.rs`)**:
  - The streaming, aggregation and top-N sinks and the parallel sort output share `MorselWindow`, `OrderedExchange` and one way to end a scan, instead of four windows and three shutdowns. What a batch or chunk does that finds no room is one function (`Turn::when_refused`). Waiting for memory has no timeout any more: a release cannot be missed.
  - A model of a budgeted scan tries every order of events with these rules and finds none that hangs. It finds one for each of the four rules that did.
  - Only a worker can wait for the window of morsels (`progress::Worker`, which does not leave its thread). The thread that starts the workers is the consumer, which alone moves the window; it hands out first morsels with `OrderedExchange::claim_first`, which never waits. A first version of this refactoring claimed them as a worker does and could hang an aggregation over several small files; the differential test against the Lean model found it before it was committed.
- **Architecture contracts (`scripts/architecture_harness.py`)**: 90 tests by name in five suites. The run fails if one is missing, ignored, failing or too slow. CI runs them on Linux. One of them (`app/reservation_tests.rs`) runs a query for each stateful operator and each parallel sink to its end, to an input error and to a reader that goes away, and expects every byte charged to `--max-memory` back when the stream is dropped.
- **Modularized `having.rs` and unified planner expression matching (`src/logical/expr_match.rs`)** (superseded by `src/logical/binding/`, above):
  - Extracted shared `TableScope`, `same_expression`, `read_from_scoped`, `find_group_key`, and single-pass `resolve_ast_group_keys` into `src/logical/expr_match.rs`, split `src/logical/having.rs` into focused submodules, and added a modular metamorphic planner test suite (`tests/planner_metamorphic/`) verifying function-case, single-table qualifier, column-order, derived-table, `ORDER BY`, and 2-/3-branch set-operation invariants across `batch1`, `batch4`, `row`, and forced-spill pipelines.
- **DuckDB fuzzer distinguishes `HUGEINT` from numeric `VARCHAR` strings (`scripts/duckdb_diff_fuzz.py`)**:
  - `run_duckdb` now runs `DESCRIBE (<sql>)` alongside each query so only genuine `HUGEINT`/`UHUGEINT` columns coerce canonical decimal strings to Python integers, eliminating false positives on unordered numeric strings (`"10"`, `"2"`) and false negatives comparing `"000123"` to `123`. Also added `--timeout` subprocess limits and a stale-binary warning when auto-selecting `target/*/logq`.
- **The DuckDB fuzzer now reaches the parallel scan and tight budgets (`scripts/duckdb_diff_fuzz.py`)**:
  - Its tables are far below the 16 MiB at which files are scanned in parallel, so `batch4` ran the plan of `batch1`. The test hook `LOGQ_PARALLEL_SCAN_MIN_BYTES` puts files of any size on the parallel scan, and `batch4` sets it. A fifth pipeline, `budget`, runs parallel scans under budgets at which a worker is admitted or refused, and a 12,000-row table of strings and nested objects (`b`) makes those budgets bind.
  - Unnamed output columns are compared as well: DuckDB is given the `_N` names explicitly.
  - A new family, `groupby_expr`, uses the expressions of `GROUP BY` in `SELECT`, `HAVING` and `ORDER BY`, in other spellings and beside output columns that have the name of a key or of a column inside one. It covers `SELECT DISTINCT` with and without `GROUP BY`, columns that share a name, positions in `ORDER BY`, and the same queries in a derived table or a CTE.
- **One buffer for the writers that need every row first (`src/app/row_buffer.rs`)**:
  - The table writer and the CSV writer each kept their rows in memory up to a cap and then in a temporary file, in two copies of the same steps, and the table's rows had once been written in an encoding that their reader did not expect. `RowBuffer<T>` does it for both, with the one encoding of its row type.
  - The CSV writer keeps the formatted fields of a row there, as the table writer keeps its cells, instead of the record: a 1 GB `SELECT *` with `--header` takes 10 s where it took 14.5 s (medians of seven paired runs; the output is the same byte for byte).
- **Tests of the parallel pipeline fail instead of hanging**:
  - The unit tests of the streaming window and of the chunk framer run under a time limit (`pipeline::test_support::within_patience`, two minutes), and the two waits that had none (`recv()` on the framer's channel, a loop until a worker waits) give up after 30 seconds with a message of their own. With the framer made to wait for ever, its test fails after 30 seconds instead of holding the run.
  - The CI test jobs have a limit of 45 minutes (they take about 13) instead of the six hours GitHub allows, and run the tests of the fuzzer's comparison.
- **The DuckDB fuzzer compares integers exactly (`scripts/duckdb_diff_fuzz.py`)**:
  - Every number was compared as a double within a relative tolerance of 1e-9, so a `COUNT` or `SUM` that was one off passed from 10^9 up, and any difference past 2^53. Two integers are now equal or not, DuckDB's `HUGEINT` (printed as a string) included; a double that holds an integer of up to 2^53 is that integer, so `round` may still be a `DOUBLE` on one side; only what a double may have rounded keeps the tolerance. Unordered rows are paired by their exact values too, where two large integers used to tie. The 4,500 queries of seeds 42, 7 and 20261212 agree with DuckDB under the exact comparison.
  - The comparison has tests of its own: `python3 -m unittest discover -s scripts -p 'test_*.py'` (`scripts/test_duckdb_diff_fuzz.py`).
- **Nested JSON & nested-path `ORDER BY` differential fuzzing (`scripts/duckdb_diff_fuzz.py`)**:
  - Added a structured 2-/3-level nested JSONL dataset (`j`) loaded into DuckDB as typed `STRUCT`s and enriched the heterogeneous/schemaless nested dataset (`n`), covering nested `SELECT` (unaliased, aliased, whole-object + leaf), nested `WHERE`, `GROUP BY`, `DISTINCT`, CTEs, joins, and projected/aliased-by-raw-path/unprojected nested-path `ORDER BY` + Top-N across all four pipelines (`batch1`, `batch4`, `spill`, `row`).
- **Modularized `src/execution/datasource/`**:
  - Split the 2,117-line `src/execution/datasource.rs` monolith into focused submodules (`format.rs`, `timestamp.rs`, `schema_fields.rs`, `compression.rs`, `reader.rs`, `tests.rs`) while preserving all existing re-exports in `datasource/mod.rs`.
- **Archived implemented numeric migration spec**:
  - Moved `docs/proposals/numeric-migration.md` to [`docs/reference/numeric-migration.md`](docs/reference/numeric-migration.md) (removing empty `docs/proposals/`) and updated repository documentation links.

## 0.5.0 - 2026-12-10

### Breaking Changes

- **Aligned ASCII table output with headers (`src/app/table_output.rs`)**:
  - Replaced `prettytable-rs` (dropping 16 transitive crates) with a self-contained ASCII table writer that emits column-name headers, aligns heterogeneous JSONL rows via column-name union (fixing left-shifted values on sparse rows), formats nested `Object`/`Array` values as compact JSON and extreme floats (`|x| >= 1e21` or `0 < |x| < 1e-6`) in scientific notation, reads batches directly, and spills buffered rows to temporary files under `--max-memory`.
- **RFC 4180 CSV output accuracy (`--output csv`)**:
  - `NULL` and `MISSING` cells now serialize as empty fields (`""`) instead of literal `<null>`, nested `Object`/`Array` values serialize as compact JSON strings instead of `{...}`/`[...]`, and extreme floats use compact scientific notation across both row and batch CSV writers.
- **Typed schemas for AWS S3 (`s3`) and Squid (`squid`) logs**:
  - Upgraded `s3` (`time` → `DateTime`; `http_status`, `bytes_sent`, `object_size`, `total_time`, `turn_around_time` → nullable `Integral`) and `squid` (`timestamp` → `DateTime` parsed from Unix epoch seconds with subsecond precision; `elapsed`, `bytes` → nullable `Integral`) from all-`String` schemas while preserving all existing column names (including S3's legacy `refererr`), mapping `-` placeholders to `NULL` and validating malformed values across row, batch, parallel, and `--on-error skip` pipelines.
- **PartiQL `NULL`/`MISSING` semantics alignment (PartiQL Spec §8 & §11.1.1)**:
  - `IS NULL` now returns `true` for both `NULL` and `MISSING`, and `IS NOT NULL` returns `false` for both (fixing `a LEFT JOIN b ... WHERE b.w IS NULL` and making `CASE WHEN g IS NULL ...` consistent with `COALESCE(g, ...)`). `IS [NOT] MISSING` continues to distinguish `MISSING` from `NULL`.
  - `GROUP BY` coerces `MISSING` group keys to `NULL` before grouping, unifying `NULL` and `MISSING` into a single `NULL` group across row, batch, parallel, and spilled pipelines (guarded in `push_having_below_groupby` so `HAVING k IS [NOT] MISSING` is never pushed below `GroupBy`).
  - `DISTINCT`, `UNION`, `INTERSECT [ALL]`, and `EXCEPT [ALL]` unify `NULL` and `MISSING` under canonical key tag `4` while preserving first-occurrence values verbatim across row, batch, parallel, and spilled pipelines.
- **Qualified star projection (`SELECT x.*`, PartiQL Spec §6.3.2)**:
  - Unaliased `SELECT x.*`, `SELECT t.*`, `SELECT a.*, b.w`, `SELECT nested.*`, and `SELECT t.nested.*` now expand the table alias's or nested object's attributes into the output tuple (and wrap non-object scalars into synthetic `_1`, `_2`, ... columns) instead of returning `{"_0": [...]}`. Aliased forms (`SELECT nested.* AS values`) preserve PartiQL path-wildcard array semantics.

### Added

- **Lateral unnest (`FROM t [AS] x, x.arr AS a [AT idx]` / `LEFT JOIN`)**:
  - Fixed `FROM t, t.path AS a` silently misplanning as a `t × t` `CrossJoin`, added `ParseError::InvalidFromPath` for invalid/unresolvable `FROM` paths, and implemented full lateral array unnesting (`Node::Unnest` + `UnnestStream`, `EXPLAIN` path rendering) supporting comma/inner and `LEFT [OUTER] JOIN` lateral unnest with optional `AT` ordinal bindings.
- **Input robustness & `--on-error fail|skip`**:
  - JSONL scanners (row, batch, parallel `FileRangeReader`, and `ChunkedStream`) now skip blank/whitespace-only lines and strip a leading UTF-8 BOM at byte 0 while preserving physical 1-based line numbers and rejecting mid-file BOMs.
  - Made built-in `clf` and `combined` regex & access-log tokenizer tolerant of `"-"` / `""` / HTTP 0.9 requests (missing protocol → `NULL`) and escaped quotes `\"` in request, referer, and user-agent fields.
  - Added `--on-error fail|skip` CLI flag (default `fail`) across every format and execution pipeline, skipping malformed input lines/records and printing `warning: skipped N malformed line(s)` to `stderr` when any lines are skipped.
- **Omitted-`AS` `SELECT` aliases, common function aliases & float `from_unixtime`**:
  - Allowed omitting `AS` in `SELECT` projection aliases (`SELECT count(*) c, k kk FROM it`) while rejecting reserved/clause keywords and keeping function argument lists strict.
  - Added `length` (`char_length`), `substr` (`substring`), and `array_length` (`cardinality`) scalar function aliases (**142 built-in scalar functions** total), and extended `from_unixtime` to accept `Float64` Unix epoch seconds (microsecond rounding with carry, rejecting non-finite/out-of-range floats).
- **Derived tables (`FROM (SELECT ...)` / `JOIN (SELECT ...)`)**:
  - Added full parser, AST desugaring, non-LATERAL correlation validation, and logical planning support for subqueries in `FROM` and `JOIN` clauses (optional `[AS] alias`, nested derived tables, `UNION`/`ORDER BY`/`LIMIT`, CTE references, `SELECT sub.*`, and weighted parse-depth guarding against stack overflow).
- **Extended datetime units across scalar functions and vectorized batch kernels**:
  - `date_trunc`: added `week` (ISO Monday 00:00:00), `month`, `quarter`, and `year` (local-offset preserving and overflow-safe at chrono boundaries).
  - `date_part`: added `millisecond`, `week`, `quarter`, `dow`/`dayofweek` (0=Sun..6=Sat), `isodow`/`day_of_week` (1=Mon..7=Sun), `doy`/`dayofyear`/`day_of_year` (1..366), and `epoch` across scalar evaluation and `TypedColumn::{DateTime, Utf8, DictUtf8}` batch kernels.
  - `date_add`: added `week`, `month`, `quarter`, and `year` (with end-of-month clamping and checked overflow).
  - `date_diff`: added `week`, and documented elapsed-whole-unit semantics (vs DuckDB's calendar-boundary count) plus the `256 KiB` recommended `--max-memory` floor for mixed-type JSON inputs.
- **Spillable `approx_count_distinct` (`HllState`), in-house Dunning `TDigest`, & unified Grace Hash Join**:
  - Replaced opaque `pdatastructs::hyperloglog::HyperLogLog` with a self-contained 256-register `HllState` (`src/execution/types/accumulator/hll.rs`) using a fixed-key `DefaultHasher` (deterministic within a given binary / Rust std version) over canonical `Value` hashes (dropping the `pdatastructs` dependency and halving per-group memory estimate to 256 bytes), enabling lossless LZ4-compressed `GROUP BY` and parallel spill for `approx_count_distinct` with bit-identical estimates across thread counts and `--max-memory` budgets (even 30,000+ groups at `256 KiB`).
  - Replaced the `tdigest` crate (removing its 547-line serde serializer extractor and duplicate `ordered-float` v2 dependency) with a self-contained Dunning merging t-digest (`src/execution/types/accumulator/tdigest.rs`, `DEFAULT_COMPRESSION = 200.0`, fixed `256`-element `Vec<f64>` flush cadence, direct binary centroid spill codec), making `approx_percentile` spill cleanly at `--max-memory >= 128 KiB` with bit-identical results across budgets and thread counts while keeping `size_of::<AccumulatorState>() <= 40`.
  - Unified batch (`batch_hash_join/grace_spill.rs`) and row (`stream/join.rs`) Grace Hash Join behind one shared `GraceBackend` / `GraceDrain` / `GraceErrorState` engine (`src/execution/grace_join.rs`), guaranteeing identical `seq > err_seq` error cutoff, immediate `MemoryBudgetExceeded` propagation on upstream left errors, accurate single-key skew fast-fail (only when all right rows truly share one key), bounded file descriptors via shared multiplexed `SpillFile`s (safe under macOS's default `ulimit -n 256`), immediate right-segment disk reclamation, bounded O(flush) run streaming, and clean post-error exhaustion, backed by comprehensive row Grace join spill tests.
- **`FULL [OUTER] JOIN` (equi, non-equi, 3-table chained, and Grace Hash Join spill)**:
  - Added full logical planning (`LogicalJoinType::Full`, non-equi `Node::FullJoin`), optimizer filter-pushdown guards (disabling both left and right pushdown below `FULL OUTER JOIN`, proved unsound by counterexample in Lean 4), row execution (`HashJoinStream` + `FullJoinStream`), vectorized batch execution (`BatchHashJoinOperator` with symmetric `LeftOutputCol` + `gather_bare_unmatched_left` scoping), and external Grace Hash Join spill on both batch and row pipelines (with dedicated `absent_right` lane, global `right_seq` tracking, O(1)-memory unmatched right-partition streaming, and exact `(u64::MAX, right_seq)` ordering + error cutoff).
- **Multi-read `stdin` temporary-file spooling**:
  - Queries that read standard input more than once (set operations, repeated CTEs, self-joins, and subqueries reading the same `stdin` stream) now automatically spool `stdin` once to a `logq-stdin-*` temporary file in `TMPDIR` (preserving raw gzip/zstd bytes for transparent decompression on every read, bypassing spooling on `LIMIT 0` and single-read streaming `stdin`, and cleaning up automatically when the stream drops). Also lifted the `StdinInJoinRightSide` restriction for single-read right-side joins, and added `Stdin spool: temporary file (read N times)` reporting to `logq explain`.
- **SQL language & log-analysis features**:
  - Added bracketed string attribute access (`t['@timestamp']`, `headers['x-forwarded-for']`, `t['from']`) across the parser, AST, binder, field analysis, and batch/row execution.
  - Added simple `CASE expr WHEN val THEN ...` syntax, `JOIN ... USING (col1, ...)`, non-equi `RIGHT [OUTER] JOIN` (`Node::RightJoin`), and full `Query` (`WITH`, `UNION`/`INTERSECT`/`EXCEPT`, `ORDER BY`, `LIMIT`, `OFFSET`) inside scalar subqueries.
  - Extended `url_*` and `host_*` scalar functions to accept `Value::String` directly alongside `HttpRequest`/`Host`; added `url_extract_parameter(url, param)`, `cidr_match(ip, cidr)`, and `is_private_ip(ip)` (142 built-in scalar functions total); added HTTP/2, HTTP/3, and `OPTIONS`/`CONNECT`/`TRACE` support in `HttpRequest` parsing.
  - Extended `logq schema` to inspect `clf`, `combined`, and custom `--format-file` regex schemas.
- **DuckDB differential fuzzer & complete function reference**:
  - Committed [`scripts/duckdb_diff_fuzz.py`](scripts/duckdb_diff_fuzz.py) to run randomized SQL differential testing against DuckDB CLI across `batch1`, `batch4`, `spill`, and `row` pipelines (plus PartiQL 4-pipeline parity shapes).
  - Added [`docs/functions.md`](docs/functions.md) documenting all 142 built-in scalar functions, 13 aggregate functions, and special SQL expressions, enforced by a registry drift-guard unit test (`all_registered_functions_are_documented`).
  - Unified datetime unit parsing (`DatePartUnit`) so `date_part`, `date_trunc`, `date_add`, and `date_diff` all accept singular and plural unit names consistently across scalar and batch kernel paths.

### Performance

- **Parallel `FULL OUTER JOIN` probing**: lifted the sequential restriction in `pipeline/planner.rs` to support morsel-parallel `FULL OUTER JOIN` probing across `MorselStreamingStream`, `MorselAggregateStream`, and `MorselTopNStream` using a lock-free `FullJoinProbeState` (`Vec<AtomicBool>` matched-row tracking + global first-left-row presence tracker) and post-EOF unmatched right-row draining in build-table order.
- **Verified optimizer upgrades (proved in Lean 4)**:
  - `push_having_below_groupby` now pushes pure group-key predicates below `GroupBy` even alongside `COUNT(*)` / `COUNT(expr)` comparisons against numeric constants (e.g., `HAVING k = 'prod' AND count(*) > 10`), justified by `finalize_count_isInt` and `compareRel_int_numeric_ok`.
  - `push_filters_below_joins` now pushes leading error-free two-valued prefix conjuncts as semi-filters below `INNER` / `LEFT` joins even when later `WHERE` conjuncts or join residuals may fail, justified by `Form.eval_and_short_circuit_of_false`, `Form.eval_and_split_of_twoValued`, and `Join.join_push_{left,right}_semifilter_fallible`.
  - Extended comma-join equi-predicate extraction to 3+ table comma-join chains so multi-way comma joins lower to left-deep `HashJoin` trees.
- **`RegexBatchScanOperator` dictionary encoding & expanded `RegexPrefilter`**: added adaptive per-column `DictUtf8` encoding (auto-disabling on high-cardinality columns) and expanded `RegexPrefilter` pushdown to cover `DateTime` comparisons, `LIKE`/`NOT LIKE`/`ILIKE`/`NOT ILIKE` (`StrPattern`), `IN`/`NOT IN`, and `IS [NOT] NULL`.
- **18 new vectorized batch kernels & typed spill drains**: added `BuiltinKernel` vectorized evaluation for `starts_with`, `ends_with`, `position`/`strpos`, `replace`, `regexp_like`, `abs`, `floor`, `ceil`/`ceiling`, `round`, `date_trunc`, `date_add`, `date_diff`, `year`, `month`, `day`, `hour`, `minute`, and `second`, plus `CellKind::DateTime` in `CASE` branch merging and a zero-copy bitmap-masking `BoundExpression::NullIf` kernel; switched `SpilledSchemaRowDrain` and `GraceHashJoinOperator` drains from `Mixed` columns to `TypedColumnBuilder`.

### Fixed

- **SQL conformance, scoping & query planning**:
  - Fixed unaliased table-name qualifiers (`SELECT u.id FROM u`, `WHERE t.id IN (SELECT u.id FROM u)`) returning `NULL` / empty results unless a wildcard appeared in `SELECT` (`single_table_scope_needed`).
  - Fixed batch bare column lookups shadowed by a matching CTE or derived-table alias (`resolve_column_path_detail`).
  - Fixed `HAVING` on qualified (`t.k`), nested (`n.x`), and expression (`k + 1`) `GROUP BY` keys and renamed `GROUP AS` clauses via unified `resolve_group_keys`.
  - Fixed `SELECT *, count(*) FROM it` without `GROUP BY` and `SELECT VALUE ... GROUP BY` validation, `ORDER BY` on `SELECT *, <extra>` and `SELECT DISTINCT *` / `a.*` with qualified keys, and fixed-format tables rejecting `FROM` aliases and `AT` indices.
  - Fixed `Formula::fold_constants` dropping runtime errors in `left AND FALSE` / `left OR TRUE` (proved exact in Lean `Form.eval_fold`), and fixed equi-join extraction suppressing errors in `JOIN ON` and comma-join `WHERE`.
  - Fixed unmatched `LEFT JOIN` rows overwriting preserved left-table columns with right-table `NULL` padding in `SELECT *` and bare-column projections (`Record::merge_unmatched`, `gather_bare_with_fallback`, proved in `Join.gatherBareLeftJoin_eq_merge`).
  - Fixed grouped query `SELECT` column ordering (`SELECT count(*) AS c, k ... GROUP BY k`), duplicate group-key aliases (`SELECT k AS k0, k AS k1 ... GROUP BY k`), omitted group keys, and `HAVING` over renamed raw group keys via unified post-`GroupBy` projection (`matches_natural_groupby` / `order_hidden_keys`).
  - Fixed `GROUP BY k` self-shadowing alias precedence (`SELECT k + 1 AS k ... GROUP BY k` now binds `k` to the input column, matching SQL/DuckDB).
  - Fixed `SELECT nested.* ... ORDER BY ...` ignoring `ORDER BY` (and `LIMIT`), and fixed `SELECT x.*, 5` synthetic `_N` column-name collisions when `x` is a scalar.
  - Fixed `WITH`-wrapped derived tables and subqueries bypassing non-LATERAL correlation checks.
  - Enabled the fast batch pipeline for aliased derived tables (`FROM (SELECT ...) s`, ~30× faster than row fallback) and corrected `EXPLAIN` fallback reason diagnostics.
- **Parser, CLI, functions & diagnostics**:
  - Removed exponential AST duplication in `COALESCE`, `NULLIF`, and non-leaf `BETWEEN` (`src/syntax/desugar.rs`), and added a vectorized `BoundExpression::Coalesce` kernel preserving exact row-major error precedence.
  - Fixed keyword boundaries (`LIKE'..'`, `CASE WHEN(..)`, `LIMIT 10OFFSET 1`), balanced `AND`/`OR` tree folding (`rebuild_and_tree` / `rebuild_conjunction`), `table_reference_list` `ChainGuard`, CTE expansion node budgets, and optional whitespace before `(` in function calls (`round (x, 2)`, `count (*)`).
  - Fixed `json_array_contains` precision false positives (`> 2^53`, `i64::MIN`, `u64 > i64::MAX`), `parse_time_interval` ignoring trailing tokens and rejecting `"0 seconds"`, `explain` / `explain --analyze` / `print_help` `BrokenPipe` panics, and multi-read `stdin` spool error origins (`stdin:line`), `LIMIT 0` short-circuiting, and `LOGQ_STDIN_ROW_READER` consistency.
  - Replaced string-matching error classification in `src/app/diagnostics.rs` with structured `ParseError` variants (`InvalidHaving`, `InvalidPercentile`, `DuplicateCte`, `PlanSizeLimitExceeded`, `InvalidSelectValue`, `InvalidOrderBy`, `InvalidGroupBy`, `InvalidSetOperation`).
- **Execution safety, memory accounting, spill & concurrency**:
  - Fixed `BatchOrderByOperator` panic/corruption on heterogeneous `UNION ALL` column layouts, and prevented parallel `HashJoin` fallback from re-opening unspooled `stdin` mid-stream.
  - Converted row operators and `BoundedTopN` to RAII `MemoryReservation`, added missing memory tracking in `BatchDistinctOperator`, `merge_states_parallel_distinct`, and `SlotSpill::Percentile`, propagated `MemoryBudgetExceeded` in `DistinctStream`, and released flushed `ApproxPercentile` buffers.
  - Replaced spin-wait backpressure in `ChunkedStream::reserve_chunk_bytes` with Condvar notification; fixed `MorselTopNStream` immediate cancellation on morsel-0 errors, deterministic error ordering in parallel spilled `GROUP BY`, `open_path`/`path_is_compressed` FIFO & `EINTR`/short-read handling, `BatchGroupByOperator::resolve_name` `ColumnScope`, `HashJoinStream` `outer_scope`, JSONL projection pushdown `variables` shadowing, `ApplicationLoadBalancerLogField::from_str`, non-Unix positional spill I/O, checked `u32::try_from` string offsets, and `TypedColumn::Mixed` `null_bm` in `field_parser.rs`.
  - Fixed row-mode Grace Hash Join false-positive `"single-key skew"` errors when two distinct keys collide in one sub-partition (`grace_join.rs`), and fixed per-partition tempfile FD exhaustion under macOS `ulimit -n 256` across both batch and row Grace Hash Join by multiplexing partitions onto shared `SpillFile`s.
  - Added LZ4-compressed partitioned hash spill to row-mode `DistinctStream` (`src/execution/stream/setop.rs`), so `SELECT DISTINCT *` spills cleanly under `--max-memory` while preserving exact first-occurrence order, demand-driven `LIMIT`, and error precedence.
  - Fixed single-group and skewed-group overflow in `GROUP BY` for `COUNT/SUM/AVG(DISTINCT)` and `PERCENTILE_DISC` (`batch_groupby/{mod,spill,ungrouped_spill}.rs`), peeling dominant heavy keys in one linear pass and finalizing externally via `UngroupedSpill` without exhausting hash recursion depth.
  - Fixed parallel JSON batch scan cancellation rollback (`rollback_to`) and defense-in-depth `&data[..len]` / `&codes[..len]` SIMD slicing in `batch_predicate.rs` and `batch_groupby/mod.rs` to prevent worker out-of-bounds panics when another worker fails first.
  - Fixed `spill/codec.rs` `decode_batch` plausibility validation for sub-byte-per-row batches (1-col `Boolean`, all-NULL `Mixed`, 0-col) and rejected zero-byte frames in `refill()`.
  - Fixed `ProjectionStream::next` premature EOF on empty unnested arrays and added proper `close()` propagation.
  - Fixed `eliminate_redundant_star_maps` to preserve `Map([Star])` scope boundaries above aliased sources/CTEs.
  - Fixed `static_plan_columns` empty-result CSV header derivation for `Star`/`StarExcept` over fixed-format CTEs and `GroupBy`.
  - Fixed `MorselAggregateStream` spawn-error cleanup to drop `chunked_rx` before joining the feeder thread, preventing deadlock.
  - Aligned row Grace Hash Join error cutoff (`seq > *err_seq`) with `BatchHashJoinOperator` so earlier matches of a failing probe row are emitted consistently.
- **Formal verification, refactoring, CI, packaging & docs**:
  - Updated the Lean 4 model and proofs to **366 audited theorems** (`Form.eval_fold`, `Form.eval_and_short_circuit_of_false`, `Form.eval_and_split_of_twoValued`, `compareRel_int_numeric_ok`, `finalize_count_isInt`, `Join.join_push_left_semifilter_fallible`, `Join.join_push_right_semifilter_fallible`, `Value.gkey_coerceMissingToNull`, `evalCond_isNull_absent`, `having_pushdown_isMissing_unsound`, `Join.gatherBareLeftJoin_eq_merge`, `Join.gatherBareFullUnmatchedLeft_eq_merge`, `Join.fullHashJoin_eq_fullJoinSpec`, `Join.join_push_left_filter_full_unsound`, `Join.join_push_right_filter_full_unsound`), extended `Logq.MultiQuery` & `tests/lean_differential.rs` to differentially check 2- and 3-table `FULL OUTER JOIN` queries, and synced PartiQL conformance cases.
  - Refactored core internals: eliminated $O(N^2)$ AST traversal clones via `ast::Expression::try_for_each_child`, removed vestigial `Variables` tuple from `logical::types::*::physical()`, shared skew-detecting spill repartitioning (`spill/partition.rs`), split `accumulator/tdigest.rs`, `pipeline/cardinality_tail.rs`, `spill/{mod,io,codec,partition}.rs`, and `app/{diagnostics,output}.rs`, unified `resolve_bare_column_index`, `fixed_schema_for_sources`, `common::last_occurrence_indices`, and `json_tokenizer::clinger_exact_f64`, and fixed double `DateTime` parsing in `regex_batch_scan.rs`.
  - Fixed `.github/workflows/CI.yml` clippy to pass `--all-features`, `Cargo.toml` crate packaging excludes so `cargo test` passes from unpacked tarballs, `Cargo.lock` & `fuzz/Cargo.lock` RustSec advisories (`serde_json 1.0.157`, `url 2.5.9`, `rustix 1.1.6`, `lru 0.18.2`, and `RUSTSEC-2026-0543` in `deny.toml`), `fuzz/parse_query.dict` + `fuzz/corpus/canonical_json/`, `scripts/check_autovec.sh` (aarch64 NEON + x86_64 AVX2), `scripts/extract_sql_corpus.py`, `scripts/bench_e2e` `Int64`/`Float64` oracles, `scripts/duckdb_diff_fuzz.py`, and documentation & Lean comments across `README.md`, `CLAUDE.md`, `CONTRIBUTING.md`, `docs/*.md`, `lean/`, and `fuzz/README.md`.
  - Removed verified dead code (test-gated 10 legacy `aggregate.rs` `HashMap` fields & `RowToBatchAdapter`, removed `CrossJoinStream::left_aliases`, `HashJoinTable::build_or_spill_with_threads`, unused `next_seq` in `ungrouped_spill.rs`, duplicate `has_output_projection` / `literal_boundary` / `desugar_nullif`, `Host::fmt` heap allocation, `benches/bench_sort.rs` unused `helpers`, `common::types::merge`, `ColumnBatch::from_mixed_columns`, `HashJoinTable::build_with_threads`, and stray fuzz logs/crash files captured as unit tests).

## 0.4.0 - 2026-12-07

### Breaking Changes

- **`Int64 / Float64` numeric migration ([numeric-migration.md](docs/reference/numeric-migration.md))**:
  - Widened runtime numeric values from `Int32 / Float32` to signed `Int64` and IEEE 754 binary64 `Float64` across the parser, logical planner, SIMD/bitmap kernels, functions, log readers, execution pipelines, and output formatters.
  - Unified cross-type numeric equality, hashing, canonical keys, and exact ordering: `Int64(n) == Float64(n as f64)` and `Int64(0) == Float64(0.0) == Float64(-0.0)` across `=`, `!=`, `IN`, `BETWEEN`, `DISTINCT`, `GROUP BY`, joins, `ORDER BY`, `array_sort`, and extrema, while preserving exact `cmp_i64_f64` ordering (`9007199254740993 > 9007199254740992.0`, `i64::MAX < 2^63`) and first-occurrence spellings.
  - Strictly validates JSON/input integers outside `i64::MIN..=i64::MAX` and non-finite floats (`1e309`) even inside pruned/ignored fields; enabled `serde_json`'s `float_roundtrip` for exact shortest binary64 round-tripping (`-0` parses as `Float64(-0.0)`).
- **Consistent quote/bracket stripping on fixed-format string fields (`elb`, `alb`, `s3`, `squid`)**: unifying the row reader and batch scan (`strip_quotes` on `DataType::String`) removes surrounding `"..."` and `[...]` delimiters consistently across files, `stdin`, shards, direct projections, and expressions (`upper(user_agent)`, `WHERE ... LIKE`). Queries that previously matched literal wrapper characters (e.g. S3 `time LIKE '[06/Feb%'` or ELB `user_agent LIKE '"%'`) now match the unquoted inner text.
- **Stricter SQL conformance on errors & unsupported syntax**:
  - Scalar subqueries returning more than one column (planning error) or more than one row (runtime error) now fail instead of returning the first cell of the first row.
  - `FULL [OUTER] JOIN` is explicitly rejected (`ParseError::UnsupportedJoin`) instead of silently binding `full` as a table alias.
  - Unparseable typed fields in ELB/ALB/S3/Squid files (including RFC 3339 leap second `18:45:60`) report `Reader Error` consistently across row, batch, parallel, and `stdin` pipelines instead of silently returning `NULL`.
  - Non-integer numeric literals in `ORDER BY` / `GROUP BY` (e.g. `ORDER BY 2.0`) and invalid `ORDER BY` keys under `DISTINCT`, aggregates, or set operations are rejected at planning time instead of silently ignored.

### Added

- **SQL language & analytical queries**:
  - Non-recursive `WITH` CTEs (`WITH a AS (...), b AS (...) <query>`), including chained and shadowing CTEs, with zero-overhead inlining into parallel pipelines for single-table CTEs.
  - Verified batch semi-join / anti-join (`WHERE expr [NOT] IN (SELECT col FROM ...)`) and `[NOT] EXISTS (SELECT ...)`, with exact three-valued `NULL`/`MISSING` semantics and demand-driven `LIMIT 1` short-circuiting for `EXISTS`.
  - Exact `COUNT(DISTINCT expr)`, `SUM(DISTINCT expr)`, and `AVG(DISTINCT expr)` (plus `MIN`/`MAX(DISTINCT)` lowering), with specialized `IntDistinctSet` / `StrDistinctSet` arenas and parallel radix-partitioned merge.
  - `GROUP BY <expression>`, `GROUP BY <select_alias>`, `GROUP BY <ordinal>`, and no-aggregate `GROUP BY` deduplication.
  - Compound `SELECT` aggregate expressions (`round(avg(v), 2)`, `sum(a) * 100.0 / count(*)`) with `HAVING` and `ORDER BY` alias support.
  - `ORDER BY` arbitrary expressions and aggregate expressions, 1-based ordinals, optional `ASC` default, `NULLS FIRST` / `NULLS LAST`, and `LIMIT n OFFSET m` / `OFFSET m LIMIT n` / standalone `OFFSET m`.
  - Unary `-`/`+`, `%` modulo operator (with vectorized `BuiltinKernel::Modulo`), `<>` inequality alias, `ILIKE` / `NOT ILIKE` (with ASCII fast path and Unicode simple case folding matching DuckDB on `ς`/`σ`, `ſ`, `µ`, `İ`), single-evaluation `COALESCE`/`NULLIF`/`BETWEEN`, multiline SQL with `--` and `/* ... */` comments, optional trailing `;`, and single-quoted / SQL-doubled string literals (`'it''s'`).
  - ISO-8601 / RFC 3339 string timestamps across all datetime functions (`time_bucket`, `date_part`, `date_add`, `date_diff`, `date_trunc`, `to_unixtime`, `year`/`month`/`day`/`hour`/`minute`/`second`/`millisecond`/`quarter`/`week`/`day_of_week`/`day_of_year`) plus `CAST(x AS TIMESTAMP)` / `DATETIME` and `try_cast(..., 'timestamp')`, backed by vectorized column kernels.
- **Formats, compression & CLI**:
  - Native RFC 4180 columnar **CSV** (`--table name:csv=...`) and **TSV** (`--table name:tsv=...`) with multi-file parallel `CsvFiles` and optional `--header` CSV output (including `SELECT *` union of columns across heterogeneous rows with spill fallback).
  - Native **Zstandard** (`.zst` / `.zstd`, including `pzstd` skippable frames) decompression alongside gzip across files, globs, and `stdin` (auto-detected by magic bytes).
  - Readable indented `logq explain` trees and **`logq explain --analyze`** (executing the query and reporting the exact physical operator tree, row counts, worker counts, and elapsed time).
  - Clean exit on downstream `BrokenPipe` (`logq ... | head`), queries starting with `--` SQL comments without requiring `--`, and file/line diagnostics without bogus `--> query:1:1` pointers for I/O or data errors.
- **Universal LZ4-compressed external spill (`--max-memory`)**:
  - Pure-Rust LZ4 block codec (`src/execution/spill.rs`), lock-free buffered `AtomicUsize` `MemoryTracker`, and single-file multiplexed `PartitionedSpillWriter` with positional `pread` and parallel partition merging.
  - External spill across **all 5 stateful operators** on both batch and row pipelines: full `ORDER BY` and bounded `ORDER BY ... LIMIT` Top-N (worker, batch, and row `top_n_records`), sequential and parallel `GROUP BY` (including ungrouped `COUNT`/`SUM`/`AVG(DISTINCT)` and `PERCENTILE_DISC`), `DISTINCT`, **Grace Hash Join** (batch `grace_spill.rs` and row `stream/join.rs`), and `INTERSECT`/`EXCEPT`.

### Fixed

- **Exact order-independent float summation (`ExactFloatSum`)**: replaced order-dependent `f64` partial-sum addition in `SUM`, `AVG`, and `AVG(DISTINCT)` with an exact superaccumulator (`src/execution/types/accumulator/exact_sum.rs`), eliminating floating-point drift across `--threads` settings and `--max-memory` spill boundaries (including `AVG(DISTINCT)` on large integers).
- **Name resolution & SQL scoping (`src/logical/parser/binder.rs`)**:
  - `ORDER BY <expr>` resolves unqualified names input-column-first, then `SELECT` alias, and errors if neither exists (`SELECT id, v + 1 AS s FROM it ORDER BY s * 2 DESC` now sorts properly, while `SELECT id, 0 - a AS a FROM it ORDER BY a + 0` still sorts by input `a`).
  - `HAVING` referencing a compound aggregate `SELECT` alias (`SELECT g, round(avg(v), 2) AS r ... GROUP BY g HAVING r > 24`) now filters above the compound-aggregate `Map` instead of returning 0 rows.
  - `SELECT * FROM it [AS] x` no longer duplicates fields both flat and nested under `x`, and join alias scopes no longer clobber bare top-level columns.
  - Unified all SQL reserved keywords into one `classify_keyword` table shared by lexer and alias parsing (`full`, `natural`, `using`, `window`, `qualify`, `values`, `fetch`, etc.), explicitly rejecting `FULL [OUTER] JOIN` rather than treating `full` as an alias.
  - Correlated subquery detection uses a deterministic static planning-time check (`check_not_correlated`) instead of runtime data inspection.
- **Set operations (`UNION`/`INTERSECT`/`EXCEPT`)**:
  - Trailing `ORDER BY`/`LIMIT`/`OFFSET` wrap the full set operation (`Query::Ordered`), and `INTERSECT` binds tighter than `UNION`/`EXCEPT` per SQL precedence.
  - `EXCEPT` (without `ALL`) deduplicates left rows in first-occurrence order across row, batch, and spill pipelines.
  - `UNION`, `INTERSECT`, and `EXCEPT` all align columns positionally across branches, and `ORDER BY` over heterogeneous branch column names accepts left-branch output names and 1-based ordinals.
- **Cross-pipeline, stdin & shard parity**:
  - Fixed-format (`elb`, `alb`, `s3`, `squid`) queries now return identical results and errors across files, `stdin`, `stdin` + `LIMIT`, shards, `--threads`, `--max-memory`, and `COUNT(*)`.
  - Queries reading `stdin` more than once (joins, set operations, CTEs, subqueries) are rejected cleanly at planning time instead of silently reading an empty second stream.
  - Scalar subqueries evaluate once before the outer query (`SemiJoinSet::eval_scalar`) instead of re-evaluating per outer row with outer fields in scope.
  - First-failing-row error precedence holds across row, batch, parallel, spill, and `LIMIT` pipelines; JSON array output (`--output json`) defers writing `[` until row 0 succeeds; mid-file parse/UTF-8/truncation errors report exact source filename/`stdin` and 1-based shard-local line numbers.
  - Fixed 3-table chained outer-join alias preservation, swapped `RIGHT JOIN` bare-column precedence, `INNER JOIN` missing-right leakage, `SELECT VALUE ... ORDER BY`, nested object array indexing (`e.f.h[0].k`), and `HighCardinalityTail` distinct/spill edge cases.
- **Parser, operator precedence & function safety**:
  - Corrected operator precedence for `IS`, `LIKE`, `IN`, `BETWEEN`, and `NOT`; balanced binary tree folding for flat `AND`/`OR` chains (`MAX_LOGICAL_CHAIN_LENGTH = 8_192`, `MAX_CHAIN_LENGTH = 768`) with distinct `"expression chain length exceeded"` vs `"query nesting depth exceeded"` errors (`MAX_PARSE_DEPTH = 96`).
  - Eliminated panics and OOM bombs in `date_add`/`date_trunc`/`time_bucket`, `element_at`, `slice`, `repeat`/`lpad`/`rpad` (16 MiB cap), `round(val, ±400)`, `sign(NaN)`, `is_nan`/`is_finite`/`is_infinite`, `rand`/`shuffle`, `url_path_*`, `regexp_extract`, and `PaddedVec`.

### Performance

- **Morsel-driven push pipeline (`src/execution/pipeline/`)**: unified parallel execution across JSONL, CSV/TSV, regex (`clf`/`combined`/custom), fixed formats (`FixedFiles`), compressed single files (`.gz`/`.zst` via `ChunkedStream`), and `stdin` (`ChunkInput::Stdin`), replacing legacy `mmap` with safe positional windowed reads (`FileRangeReader`, zero `unsafe` mappings; peak scan RSS 1,032 → 11–13 MiB).
- **JSONL scanning & `SELECT *` late materialization**: hand-written SIMD (`aarch64` NEON / `x86_64` SSE2) zero-copy window JSONL tokenizer (`src/execution/json_tokenizer.rs`), key-position prediction (`KeyResolver`, including `count(*)`), direct typed extraction of static nested JSON paths (`CompiledTarget::Nested`, zero `LinkedHashMap`s), and late-materialized `SELECT *` with zero-DOM `canonical_json_bytes` pass-through.
- **Vectorized kernels & pushdowns**: typed column kernels for arithmetic (`+ - * / %`, unary `-`), `CASE WHEN`, `CAST` (including `TIMESTAMP`), `lower`/`upper`/`trim`/`substring`/`char_length`/`split_part`/`||`, `date_part`/`time_bucket`, and computed `WHERE` comparisons, `LIKE`/`ILIKE`, `IN`/`NOT IN`, and `IS [NOT] NULL/MISSING` (with dictionary pushdown and regex-free `LikeShape` byte matchers); `RegexPrefilter` pushdown for `clf`/`combined`/custom regex scans; and Lean-verified optimizer passes (`push_filters_below_joins`, `push_having_below_groupby`, `push_limit_into_union_all`, `dedup_groupby_map_projections`, `rewrite_count_distinct`).
- **Parallel aggregation, joins, sorting & output**:
  - High-cardinality flat-arena `GROUP BY` (`Int64`/`Utf8`/`DictUtf8` key stores, partitioned parallel merge, typed column output, fused lazy Top-N), parallel family-partitioned `MIN`/`MAX`/`FIRST`/`LAST`, parallel `COUNT(DISTINCT)`/`SUM(DISTINCT)`/`PERCENTILE_DISC`/`APPROX_COUNT_DISTINCT`, and $O(1)$ incremental memory accounting for `PercentileDiscState` (eliminating quadratic slowdown under `--max-memory`).
  - Parallel batch hash joins (`INNER`/`LEFT`/`RIGHT`) with 64-way parallel radix-partitioned builds for large build sides, zero-copy `Utf8` keys, and automatic left-side bucketed builds (`BucketJoin`) when `left_bytes <= right_bytes / 2`.
  - Parallel columnar full `ORDER BY` (`prefix_sort` + `columnar_sort`), single-heap-per-worker `ColumnTopN` with running spill cutoff and tight 1–2 MiB budget tuning (`TOP_N_WORKER_BUDGET = 256 KiB`), and multi-threaded batch-native JSON/NDJSON/CSV output formatting (`FormatPool`).
- **Benchmark highlights (Apple M4 Pro, answer-checked against DuckDB 2.0.1 explicit schema on 1 GB / 4.68M-row JSONL, 12 threads)**:
  - Beats DuckDB 2.0.1 on **16/16** core queries (geometric mean **0.65×** DuckDB, ~1.55× faster) with only +2.0% widening cost from `i32/f32` to `i64/f64`.
  - `SELECT * WHERE latency > 4.99`: 5,037 → **140 ms** (DuckDB: 297 ms); `combined` 1.07 GB `count(*)`: 9,128 → **105 ms**; 1 GB full `ORDER BY` (2 cols): 1,484 → **229 ms** (DuckDB: 328 ms); `GROUP BY request_id` (4.68M groups, emit all): 295 → **153 ms** (DuckDB: 214 ms); `GROUP BY` 500K keys under `--max-memory 16MiB`: 344 → **167 ms**; `stdin` `GROUP BY status_code` (1M rows): 451 → **61 ms** (DuckDB: 123 ms).

### Formal Verification

- **Lean 4 mechanized semantics (`lean/Logq/`, `lean/Logq/Audit.lean`)**: **351 audited headline theorems** (standard axioms only; zero `sorry`, zero `native_decide`) covering three-valued logic, predicate/bitmap equivalence, `LIKE`/`ILIKE`, `Int64`/`Float64` exact comparison and `%`/unary `-` arithmetic, exact commutative/associative float summation (`ExactSum`), all 13 accumulators and parallel/partitioned/spilled `GROUP BY` & `DISTINCT`, stable/external/Top-N/`NULLS FIRST|LAST`/late-materialized sorting, `INNER`/`LEFT`/`RIGHT`/chained/bucketed/Grace-spilled joins, semi/anti-joins, positional set operations & precedence, scalar subqueries, compound aggregate `HAVING`, static nested JSON flattening, Clinger `POW10` bounds, `FileRangeReader::aligned_range`, `RegexPrefilter`, and verified optimizer passes.
- **Expanded Lean differential suite (`tests/lean_differential.rs`)**: cross-checks row, batch, parallel, left-build, sort-spill, hash-spill, and join-spill pipelines bit-for-bit (0-ULP) against the Lean reference interpreter across single-table, multi-table, `SELECT *`, and fixed-format (file/stdin/shards/`LIMIT`/`--max-memory`) workloads — including `ILIKE`, unary `-`, `%`, `NULLS FIRST|LAST`, compound aggregate + `HAVING` alias, `ORDER BY` on aliases/ordinals, heterogeneous set-op columns, and `SELECT * FROM it [AS] alias`.
- **Fuzzing, Miri, Kani & strengthened regressions**: added differential cargo-fuzz targets for `json_scan` and `canonical_json` (plus refreshed `parse_query` corpus), narrow-scope Miri and Kani harnesses, parallel `RegexPrefilter` tests (`explain --analyze`), exact shard filename & line-number error tests, and removed all `Ok(())`-only assertions in `src/app/tests.rs`.

### Refactoring & Cleanup

- Introduced unified query binder module `src/logical/parser/binder.rs` and modularized `src/logical/parser/`, `src/execution/stream/`, `src/execution/types/` (including `accumulator/`), `src/execution/batch_groupby/`, `src/execution/batch_hash_join/`, `src/execution/batch_kernels/`, `src/execution/pipeline/{streaming_sink,aggregate_sink}.rs`, `src/execution/group_key.rs`, and `src/app/`.
- Decomposed large functions (`apply_order_offset_limit`, `aggregate_sink::consume`, `row_build::get_rows_with_context`, `try_get_batch_limited`, `parse_query_with_ctes`), added `Node::map_children` and `ast::Expression` traversal helpers, shared `SpilledSchemaRowDrain`, and removed legacy `parallel.rs` scan paths, `json_gzip.rs`, `lazy_static`/`anyhow` dependencies, and 14 inline test blocks extracted into `*_tests.rs` files.

### Documentation

- Reorganized `docs/` ([docs/README.md](docs/README.md), [docs/verification.md](docs/verification.md), [docs/architecture.md](docs/architecture.md), [docs/benchmarks.md](docs/benchmarks.md), [CONTRIBUTING.md](CONTRIBUTING.md), dated performance reports under `docs/performance/`), removed obsolete `docs/plans/` drafts, excluded `lean/` from published crates, and synchronized `README.md`, `CLAUDE.md`, `docs/verification.md`, and `docs/architecture.md` with the 351 Lean theorems and Round 3 behavior.

## 0.3.0 - 2026-09-07

### execution, reuse, and capacity milestones (2026-09-06)

- Prune unneeded nested object descendants across JSONL row, batch, gzip and parallel readers, while validating every consumed JSON value. Index column projection masks once per batch and retain safe whole-value fallbacks for arrays, wildcards and scoped paths.
- Serialize JSON/NDJSON directly from borrowed batch columns, preserving field order, duplicate-alias replacement, Float32 spelling, lazy errors and output failure propagation. Add trusted Float32 column addition and constant multiplication kernels with per-operation rounding and scalar fallbacks.
- Support HAVING aggregate calls, including hidden aggregate outputs; reject unsupported global and nested-aggregate forms clearly. Bind nested, array and aliased aggregate inputs to their materialized columns without overwriting grouping keys or other aggregate arguments.
- Keep SQL constants out of the source-field namespace, apply FROM aliases to stdin consistently with files, and fix duplicate-alias full-sort/Top-N binding and a Top-N panic. Accept following clauses after IN, postfix and CAST expressions.
- Add a same-engine fresh/reused-plan diagnostic and a bounded fixed-schema external-sort example with temporary-disk quotas and exact-output validation. Retain both as experiments: measurements do not justify a production session API, and production spilling still needs lossless dynamic-value storage and shared query accounting.
- Add generated cross-path correctness checks and a generated conformance index checked in CI. Runtime numbers remain Int32/Float32.
- Publish reproducible CLI, lifecycle, kernel and external-sort runners with independent answer checks, immutable manifests and archived source/binary identities. Record the completed plan, [measured adoption decisions](docs/performance/2026-09-06-execution.md), and a proposed [Int64/Float64 compatibility contract](docs/reference/numeric-migration.md).

### correctness, performance, and documentation audit (2026-09-06)

- Read every member of concatenated gzip files, including rows split across members, and report corruption or truncation in later members. Keep JSON prefix LIMIT demand-driven for simple projections, filters, and DISTINCT.
- Preserve literal-prefixed field names and scientific notation; allow spaced operators after CAST, CASE, and postfix predicates. Validate aggregate arity and percentile bounds during planning, accept case-insensitive aggregate names, and prevent zero-argument scalar calls or non-boolean arithmetic predicates from panicking.
- Correct Unicode character lengths, extreme substring/split indexes, integer overflow and invalid bit shifts. Validate arity on public function-registry calls and give array_sort the same total ordering as ORDER BY. MIN/MAX and percentiles ignore NULL/MISSING; mixed numeric extrema, discrete percentile ranks/endpoints, and descending approximate percentiles now return correct results.
- Propagate final output-write failures for every query output format and schema tables, reject unknown schema formats with a failing exit status, and accept underscores in table names.
- Bound parallel newline searches for oversized log rows, reduce Levenshtein workspace to the shorter string, stop split_part after the requested segment, and reuse cached regex matching workspace. Add correctness and allocation regressions for these paths.
- Protect benchmark result directories from accidental reuse so failed reruns cannot mix new samples with an earlier report.
- Refresh current architecture, CLI examples, development checks, memory and numeric limits, and historical benchmark labels.
- Make closed-stdout regressions deterministic when macOS tests launch subprocesses concurrently.

### next performance milestones (2026-09-05)

- Borrow nested batch values when resolving paths, retain movable columns in mixed projections, and evaluate supported complex predicates without copying unrelated columns. Preserve aliases, active masks, lazy errors and demand-driven LIMIT; budgeted mixed projections retain their existing materialization policy.
- Add answer-checked narrow/wide, predicate-selectivity, plain/gzip and 1/8/32/125-file controls, with paired CPU/wall measurements and reproducible input manifests.
- Execute eligible JSONL shards through one bounded worker pool with per-file filtering, projection and partial aggregation, including independent gzip decoders. Preserve ordered merging and cancellation; non-regular inputs retain lazy sequential processing so later FIFOs cannot block earlier errors.
- Use flate2's Rust zlib-rs backend after isolated decode/parse/CLI comparisons; keep the pinned flate2 version and Rust 1.85 compatibility requirement.
- Pipeline eligible single-gzip full aggregations through bounded decoded chunks and worker-local filters, expressions and aggregate states. Count the decoder within `--threads`; preserve one-thread and memory-budget fallbacks, decoded-prefix errors, cancellation and worker teardown.
- Bind batch calls to their actual function definitions and specialize trusted Float32 Plus chains into typed output, preserving per-step rounding, custom functions, masks, duplicate aliases and lazy errors. Serialize borrowed JSON/NDJSON records without rebuilding object trees, retaining exact public float formatting.
- Add diagnostic aggregation, expression, reader/task and gzip phase probes. Keep plain aggregate task scheduling unchanged after skew controls; do not enable broader kernels from isolated timings alone.
- Add opt-in Parquet/persisted ClickHouse reuse experiments with full representation checks, immutable prepared identities, preparation/storage costs and actual 1/10/100-query fresh-process and session controls. General transparent caching remains deferred outside the validated input contract.
- Resolve the existing lru dependency to 0.18.2 for RUSTSEC-2026-0253 and pass the advisory gates.
- Record final paired CLI controls, phase measurements, adoption decisions and limitations in [the next-milestones report](docs/performance/2026-09-05-next-milestones.md).

### performance expansion (2026-09-05)

- Build homogeneous JSONL primitive columns directly, avoiding per-row owned values and long-string allocations; preserve strict parsing, duplicate keys, mixed types and validity masks. Use a 64 KiB sequential JSON buffer.
- Execute supported JSONL projections and computed aggregate inputs with bound batch expressions. Preserve active-row masks, lazy CASE branches, duplicate aliases and demand-driven expression LIMIT behavior; fixed-format expressions retain their existing reader semantics.
- Correct computed SUM/AVG/COUNT inputs that previously read missing projection fields. Keep separate function occurrences independent and report COUNT/approximate cardinality outside the public Int32 range instead of silently narrowing, including the fixed-format COUNT scan fast path.
- Add deterministic paired workloads with independent answer checking, thread/CPU/RSS controls and reproducible provenance. Add identical-kernel JSON reader and allocation probes; JSON dictionary construction remains experimental because measured total query cost did not show a stable benefit.
- Track implementation and the acceptance criteria for subsequent aggregation, Top-K, shard scheduling, spilling, columnar reuse and numeric-width work.
- Recorded paired 100K/500K-row workloads, isolated scanner/allocation experiments and original JSONL/ELB/ClickHouse controls in [the expansion report](docs/performance/2026-09-05-expansion.md), including the remaining COUNT gap and CPU/RSS tradeoffs.

### performance corrections (2026-09-05)

- Parse JSONL directly into required root fields and typed batches while validating ignored input; preserve nested values, NULL/MISSING, duplicate keys and aliases. Keep unsupported dynamic projections on the strict row reader.
- Execute scans with shared mmap ranges, lazy file opening, bounded queues and controlled workers. Small ordered scan tasks avoid queue stalls; worker-local COUNT/SUM/AVG states merge without rounding intermediate results. `--threads 0` now resolves to available CPUs.
- Preserve batch execution under `--max-memory`, charging queued batches and retained grouping, sorting, DISTINCT and bucket state through shared reservations. Failures cancel workers and return nonzero CLI status.
- Correct COUNT(column), aggregate aliases and schemas, typed/Mixed grouping equality, NULL/MISSING predicates and aggregates, projection dependencies, stable mixed-value sorting, duplicate aliases and constant projections. Accumulate SUM in f64 and round once to the existing public f32 representation.
- Skip unchanged memory reservations so a generous budget does not serialize fixed-size parallel aggregate updates.
- Reuse LIKE regex search caches and dictionary matching, tokenizer offset storage and group key buffers. Compare TopK keys before constructing rejected payloads, and move full-sort output through its permutation.
- Compile time-bucket intervals once and aggregate computed batch buckets without assuming raw logs are sorted. Preserve timezone offsets, fractional timestamps and arbitrary input ordering.
- Make benchmark queries fail visibly, validate answers against an independent oracle, fix multi-key ORDER BY parsing and LIMIT timing, and record thread settings, data/query/binary hashes and build provenance.
- Recorded answer-checked 100 MiB/1 GiB comparisons, 1/2/4/8-thread scaling and memory-ceiling controls in [the performance report](docs/performance/2026-09-05-results.md).

## 0.2.0 - 2026-07-11

- Query a substantially expanded PartiQL subset, including INNER/RIGHT joins, subqueries, set operations, three-valued NULL/MISSING logic, approximate aggregates, array/string/date functions, and completed `time_bucket` intervals.
- Read gzip files transparently and scan deterministic globs or comma-separated shards without concatenating them first.
- Query schema-free JSONL, custom named-capture regex formats, and built-in Apache/nginx `clf` and `combined` logs.
- Stream newline-delimited JSON with `--output ndjson`; inspect batch/row selection with pipeline-aware `explain`; cap materializing queries with `--max-memory`.
- Diagnose syntax, planning, schema, and runtime failures with source locations, carets, contextual hints, and did-you-mean suggestions.
- Bound `ORDER BY ... LIMIT` memory to O(k), retain fixed-schema batch execution where supported, and publish reproducible end-to-end performance and memory measurements.
- Require Rust 1.85 or newer and ship current, advisory-clean dependencies with multi-platform CI.

## Current Status
Phase 4 complete. All phases done.

## Improvement Roadmap (2026-07-11)

- **WS1:** Cleared all compiler and Clippy warnings through Rust 1.97, restored all-target benchmark compilation, and modernized CI with current GitHub Actions, strict formatting/Clippy gates, an all-features check, and Linux/macOS/Windows tests.
- **WS2:** Added transparent gzip input plus deterministic glob and comma-list expansion for tables. Mixed compressed/plain shards are supported, while eligible plain files retain per-file mmap scanning.
- **WS3:** Migrated from clap 2's YAML configuration to clap 4's derive API, with version metadata sourced directly from `Cargo.toml`. Replaced the unmaintained `json` crate with `serde_json`, preserving JSONL field order and making nested objects/arrays round-trip through JSON output. Adopted Rust edition 2024 with a documented and CI-tested Rust 1.85 MSRV. Updated the remaining dependency graph to the newest MSRV-compatible releases, removed unused or vulnerable direct dependencies, and modernized chrono/criterion call sites. CI now rejects RustSec advisories through both `cargo audit` and `cargo deny`.
- **WS4:** Added a nightly parser-fuzz target with 221 source-derived seeds and a one-minute non-blocking CI smoke run, plus six proptest properties for numeric comparisons, three-valued logic, null arithmetic, and null ordering. Fuzzing found and fixed panics on overflowing integers and `LIMIT` values. Added a 54-case, source-attributed PartiQL execution subset with a reasoned skip list for unsupported upstream areas.
- **WS5:** Added deterministic 100 MB/1 GB ELB, ALB, and JSONL dataset generation (including gzip), a hyperfine-based four-tool comparison harness, peak-RSS collection, and Markdown formatting. Published the 100 MiB JSONL results and recorded the scan, grouping, LIKE, and top-N gaps that feed WS8.
- **WS6:** Added statement-level syntax locations and hand-rendered multi-line caret diagnostics, with targeted hints for malformed syntax. Planner errors now identify and suggest functions, tables, and fixed-schema columns while preserving PartiQL `MISSING` behavior for dynamic JSONL fields. Runtime type and argument failures retain query context and point to the failing expression.
- **WS7a:** Audited INNER, bare, and RIGHT OUTER JOIN behavior across aliases, NULL keys, unmatched rows, aggregation, and residual predicates. Fixed qualified table scopes in hash and nested-loop joins and kept output columns in SELECT-list order.
- **WS7b:** Added user-defined regex log formats through `--table it:regex=... --format-file definition.toml`. Named captures become columns with optional integer, float, and chrono-formatted datetime types; the normal stdin, gzip, glob, and multi-file readers remain available.
- **WS7c:** Added `clf` and `combined` formats for standard Apache/nginx logs as predefined definitions on the regex-format engine, including typed timestamps, status codes, byte counts, and null handling for `-` numeric placeholders.
- **WS7d:** Completed `time_bucket` with compact `s`/`m`/`h`/`d` intervals and offset-preserving calendar-day buckets, including grouped coverage through both batch and row execution pipelines.
- **WS7e:** Added streaming `--output ndjson`, emitting one JSON object per row without buffering the complete result set.
- **WS8 (observability):** Extended `explain` with the selected batch/row execution pipeline and a specific plan-node reason whenever batch execution falls back.
- **WS8 (top-N):** Added bounded-heap execution for `ORDER BY ... LIMIT` in both batch and row pipelines, with tests that cap retained candidates at `k`. Corrected parallel batch planning so LIMIT never truncates the input before sorting, grouping, filtering, or deduplication.
- **WS8 (ceilings):** Measured the deterministic 1 GiB JSONL corpus: high-cardinality GROUP BY peaked at 1,318.6 MiB RSS, full ORDER BY at 2,140.6 MiB, and DISTINCT at 1,485.4 MiB. The WS5 query set consistently falls back at the dynamic JSONL datasource rather than at an unsupported batch operator.
- **WS8 (memory budget):** Added `--max-memory` with byte and `KiB`/`MiB`/`GiB` values. One query-wide tracker now covers sorting, top-N, grouping, deduplication, set operations, and materialized joins, while JSON array output streams without retaining the full result. Execution aborts with a clear error before combined estimated state crosses the ceiling.
- **WS9:** Published version 0.2.0 to crates.io and released dist 0.32.0 binaries for Apple Silicon/Intel macOS, x86-64 musl Linux, and x86-64 Windows, with shell and PowerShell installers and checksums attached to the `v0.2.0` GitHub Release.

## Completed Tasks

### Phase 0: Code Cleanup (2026-04-04)
- **Step 1:** Fixed case-sensitivity — replaced all `tag()` with `tag_no_case()`, expanded KEYWORDS list, removed lowercasing. Fixed precedence table panic on uppercase AND/OR.
- **Step 2:** Migrated `failure` to `thiserror`/`anyhow` — 13 error types, 23 manual `From` impls replaced. Net -210 lines.
- **Step 3:** Deduplicated `get_value_by_path_expr` into common/types.rs.
- **Step 4:** Fixed `ApproxCountDistinctAggregate::PartialEq` stub.
- **Step 5:** Fixed version mismatch (cli.yml → 0.1.19).
- **Step 6:** Fixed `is_match_group_by_fields` nondeterministic HashSet bug.
- **Step 7:** Fixed `LimitStream` early termination bug.

### Phase 1: Foundation (2026-04-04)
- **Step 8:** Float arithmetic + NULL/MISSING propagation in binary ops.
- **Step 9:** Int/Float coercion in comparisons, NULL returns None.
- **Step 10:** Three-valued logic — Formula::evaluate returns Option<bool>.
- **Step 11:** IS [NOT] NULL/MISSING operators + NULL/MISSING literals.
- **Step 12:** ORDER BY handles NULL/MISSING (last ASC, first DESC).
- **Step 13:** Multi-branch CASE WHEN.
- **Step 14:** parse_logic handles FuncCall/CaseWhen/Column via ExpressionPredicate.

### Phase 2: Expressions (2026-04-04)
- **Step 15:** Post-parse AST desugaring infrastructure (desugar.rs).
- **Step 16:** LIKE/NOT LIKE with % and _ wildcards (regex-based, NULL propagation).
- **Step 17:** BETWEEN/NOT BETWEEN parsed as postfix, desugared to >= AND <=.
- **Step 18:** IN/NOT IN with NULL-aware membership testing.
- **Step 19:** CAST(expr AS type) for Int/Float/Varchar/Boolean conversions.
- **Step 20:** String concatenation (||) as binary operator.
- **Step 21:** COALESCE/NULLIF desugared to CASE WHEN.
- **Step 22:** String functions (UPPER, LOWER, CHAR_LENGTH, SUBSTRING, TRIM) + date_part extended to Hour/Day/Month/Year.

### Phase 3: Clauses & Query Structure (2026-04-04)
- **Step 23:** SELECT VALUE for scalar/tuple/array value constructors.
- **Step 24:** DISTINCT via DistinctStream with HashSet dedup.
- **Step 25:** Path wildcards ([*] and .*) for array/tuple iteration.
- **Step 26:** CROSS JOIN (explicit and comma syntax) with nested-loop stream.
- **Step 27:** LEFT [OUTER] JOIN ... ON with NULL-padded non-matching rows. Refactored AST to use FromClause enum (Tables | Join) instead of Vec<TableReference>.
- **Step 28:** Non-correlated scalar subqueries in WHERE and SELECT. Added Expression::Subquery, recursive parse_query, data_source to ParsingContext.

### Phase 4: Set Operations (2026-04-04)
- **Step 29:** UNION / UNION ALL — top-level Query enum wrapping SelectStatement + SetOp. UnionStream drains left then right. UNION uses Distinct for dedup.
- **Step 30:** INTERSECT / EXCEPT (+ ALL variants) — materializes right query into multiset, filters left. Fixed IN/INTERSECT parser ambiguity with word boundary check.
- **Step 31:** Comprehensive integration tests exercising full pipeline.

### Performance Optimization (2026-04-05)

**Benchmark infrastructure:** Added Criterion microbenchmarks for parser (6 tiers), execution (E2E + operators), datasource (5 formats), and UDFs (6 functions).

**Optimizations applied (Rounds 1–15):**
- Replaced `HashMap` with `hashbrown::HashMap` across codebase (5–10% across all ops)
- Pre-sized `Variables` maps via `with_capacity` in hot paths
- Eliminated redundant `to_lowercase()` calls in GroupBy key comparison
- Converted `DateTime` from `Box<DateTime>` to inline `Value::DateTime(DateTime)` (udf -42%)
- Switched datasource field storage from `BTreeMap` to `Vec<(String,Value)>` → `LinkedHashMap`
- Pre-allocated `FunctionRegistry` HashMap capacity, hoisted registry creation out of bench loops
- Added `into_tuples()` consuming method to avoid cloning record fields at output
- Zero-clone rename-free projection path in MapStream

**Attempted but reverted:**
- Projection pushdown (skipping unused fields in datasource parser): correct in principle but `count(*)` leaks `Named::Star` into the Map projection list, causing `collect_needed_fields` to treat all GROUP BY queries as `SELECT *`. Would require top-down pushdown rewrite to fix correctly.

**Final benchmark results (cumulative):**
| Benchmark | Before | After | Improvement |
|-----------|--------|-------|-------------|
| E1 (scan+limit) | 121 us | 31.9 us | 74% |
| E2 (groupby+count) | 6.79 ms | 2.16 ms | 68% |
| E3 (filter+orderby) | 8.58 us | 2.19 us | 74% |
| map/100K | 75.4 ms | 21.4 ms | 72% |
| filter/100K | 52.8 ms | 14.9 ms | 72% |
| datasource/ELB | 2.89 ms | 933 us | 68% |

## Failed Approaches
- Worktree isolation caused branch confusion when two agents ran in parallel. Avoided worktrees after that.

## Known Limitations
- No correlated subqueries (only non-correlated scalar subqueries supported)
- No window functions
- No PIVOT, Ion literals, bag literals
