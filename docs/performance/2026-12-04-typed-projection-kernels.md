# Typed projection kernels; computed projections over fixed formats in batches (2026-12-04)

A roadmap claimed that computed projections evaluate one `Value` at a time — only a chain of
`Float64` `+`/`*` had a column path — and that computed projections over ELB, ALB, S3 and
Squid files fall back to the row pipeline. This report checks both claims, describes what
was changed, and gives the measurements. Commits `dadba72` … `59714bf` on
`perf/route5-typed-projection-kernels`; base is `dd34cea` (`perf/route4-sort-spill-rss`).

**Summary.** Medians in milliseconds, default threads (12).

| 1 GB JSONL, 4,680,190 rows | base `dd34cea` | this branch | DuckDB 2.0.1 |
| --- | ---: | ---: | ---: |
| `lower(method)`, `upper(region)`, `split_part(path, '/', 5)` | 348.8 | 178.6 | 228.4 |
| `request_id`, `user_agent like '%Firefox%'` | 201.7 | 142.7 | 171.5 |
| `request_id`, `cast(status_code as varchar)`, `cast(bytes as float)` | 179.0 | 151.2 | 186.6 |
| `request_id`, `bytes * 8 / 1024`, `case when status_code >= 500 then 'err' else 'ok' end` | 182.8 | 154.1 | 189.9 |
| `request_id`, `bytes * 8 / 1024` | 158.3 | 143.5 | 169.2 |
| `request_id`, `case when status_code >= 500 then 'err' else 'ok' end` | 152.3 | 140.7 | 167.7 |

| 1 GB ELB, 4,710,764 rows | base `dd34cea` | this branch |
| --- | ---: | ---: |
| `elb_status_code`, `sent_bytes * 8 / 1024` | 7,744 | 223 |
| `sum(sent_bytes * 8)` | 7,099 | 195 |
| `upper(user_agent)`, `backend_processing_time * 1000.0` | 8,537 | 236 |

Every answer is unchanged: the output of the two binaries is byte-identical for every query
above in NDJSON and CSV, and logq's CSV equals DuckDB's (byte for byte on five of the six
JSONL queries; value for value on the cast, where the two print a whole float differently).
One class of queries outside this table changes on purpose, because the base was wrong; see
"A defect in the base".

## What the claims looked like when measured

Checked with `logq explain`, with `/usr/bin/sample` profiles of single-threaded runs, and
by timing each expression against the plain projection of the same columns.

1. **"Only `Float64` `+`/`*` chains have a column path."** Confirmed in the code
   (`float_arithmetic_column`), and every other expression kind cost measurable time. On one
   thread, over the plain projection of the same columns (paired medians, table below):
   string functions +106%, a projected `LIKE` +32%, `CAST` +28%, `Int64` arithmetic +19%,
   `CASE` +14%. The profile of the string query was the row loop itself: `memmove`,
   `CompactString` growth, lossy UTF-8 conversion and the case-mapping iterators — 1,188 of
   1,965 samples, 60% — where a column kernel needs one arena. None of the five items was dropped.
2. **"Computed projections over fixed formats use the row pipeline."** Confirmed
   (`Map: general batch expressions require JSONL input`), and far larger than the kernels:
   `select elb_status_code, sent_bytes * 8 / 1024` took 7.7 s where the plain projection of
   the same two columns took 0.14 s. It was done first.
3. **The reason given for that fallback** — the batch scan and the row reader differ on
   quoted strings and invalid tokens — is true and understates it; see the next section.

The order of work followed the measured benefit, not the roadmap's list: fixed formats,
strings, `LIKE`, `CAST`, `Int64` arithmetic, `CASE`.

## Changes

- **A row-compatible fixed-format scan** (`batch_scan.rs`, `field_parser.rs`,
  `batch_tokenizer.rs`; `dadba72`). The lenient batch scan strips the quotes of a string,
  turns a token that does not parse into NULL (at `dd34cea`; see "After merging `master`"),
  skips blank lines and looks only at the fields the query reads. The row reader keeps the quotes, fails with `Reader Error` on
  such a token in *any* field of the line, and returns a record of NULLs for a blank line.
  `FixedScanMode::RowCompatible` is the row reader exactly: its token boundaries (compared
  with `LogTokenizer` on every line of up to six bytes over the bytes either tokenizer
  treats specially), its framing, its values, and its error for the first rejected line,
  raised after the rows before it — sequentially and across parallel morsels. Which reader a
  source gets is the one the previous binary used for it; `Node::fixed_scan_below` replays
  that decision. Computed projections then run in batches on either.
- **A kernel framework** (`batch_kernels.rs`, `batch_project.rs`; `978113e`).
  `BoundExpression::evaluate_column` evaluates an expression over a whole batch where the
  operand columns' types determine the result, and declines otherwise, which leaves the
  expression to the row evaluator. Errors keep row order through a *frontier*: subexpressions
  are evaluated in the row evaluator's order, each over the rows before the first failure
  found so far, so evaluation ends at the first failing row with the error of the first
  subexpression that fails on it. Expressions without a kernel are then evaluated row by row
  up to exactly that point, so their side effects and errors are those of the row loop.
  Kernels are selected by a tag only the function library's own registration sets, never by
  name.
- **String kernels** (`978113e`): `lower`, `upper`, `split_part` — once per dictionary entry
  of a dictionary column, whose rows keep their codes; into one byte arena for a plain
  string column.
- **Formulas as values** (`720ddf0`): `x LIKE p`, comparisons, `AND`/`OR`/`NOT`, `IS NULL`,
  `IN` in the SELECT list go through the bitmap evaluator of WHERE; when a row fails, the
  formula is re-evaluated row by row up to the first failing row.
- **`CAST` kernels** (`e75bf31`) between `Int`, `Float`, `Varchar` and `Boolean`; strings
  parse once per dictionary entry.
- **Checked `Int64` arithmetic** (`694ff42`): `+ - * /` over integer columns and constants
  in one branch-free pass that stores wrapping results and records only whether some row
  overflowed; a second pass over the evaluated rows finds the first row that really does.
  Integer division by zero is NULL. `Int64`/`Float64` mixes give the row evaluator's float.
- **`CASE WHEN` on selection bitmaps** (`60b1f9f`): each condition on the rows no earlier
  branch took, each value on the rows its condition is TRUE for; branches of one type are
  merged into a typed column (constant strings into a dictionary with one code per row).
- **Proofs** (`lean/Logq/Kernel.lean`; `59714bf`): the frontier, conditions, `CASE` on
  selection masks and the `Int64` kernel; see "Verification".

Budgeted queries (`--max-memory`) keep the row evaluation of projections, as the `Float64`
chain did before.

## Setup

| Item | Value |
| --- | --- |
| Host | Apple M4 Pro (8 performance + 4 efficiency cores), 24 GB, macOS 27.0.1 |
| logq | Release builds (rustc 1.97.0): base `dd34cea` from a `git archive` export (SHA-256 `36387629…`), new `59714bf` (SHA-256 `2d28a3a5…`). The commit that follows it only keeps the kernels from starting on an expression that contains a function without one; its binary gives the same bytes for every query here and the same time on the mixed query. |
| DuckDB | 2.0.1 (`8d78114e90`), `COPY (…) TO '/dev/null' (FORMAT json)` over `read_ndjson` with explicit `columns`; integer division written `//` |
| Data | `scripts/bench_e2e/gen_data.py` seed `20260711`: `jsonl-1gb.jsonl`, 4,680,190 rows, SHA-256 `cc87df37…`; `elb-1gb.log` from the same generator's `elb_row`, 4,710,764 rows, 1,073,741,825 bytes, SHA-256 `fbca65f9…` |
| Timing | hyperfine 1.20.0. Each query is timed in two invocations that pair all its commands, the second with the commands in reverse order; the value is the median of both invocations' runs. JSONL at default threads: 2 warmups and 7 runs each (14 samples); one thread: 1 warmup and 5 runs (10 samples); ELB: 1 warmup and 3 runs (6 samples; a base run takes 8 s). Output discarded by hyperfine, warm page cache. `ps` showed no compiler before and after every invocation. The two invocations' medians agree within 5% for every cell except the base's ELB plain projection (158 and 137 ms). |
| Answers | MD5 of the full output, base against new, for every query in NDJSON and CSV; logq's CSV against DuckDB's `COPY … (FORMAT csv, HEADER false)` |

## Timings

Medians in milliseconds; ratios below 1 mean the new binary is faster.

### 1 GB JSONL, default threads

| Query | base | new | DuckDB | new / base | new / DuckDB |
| --- | ---: | ---: | ---: | ---: | ---: |
| `select request_id, bytes, status_code from it` (no expression) | 151.9 | 150.5 | 184.3 | 0.99 | 0.82 |
| `select request_id, bytes * 8 / 1024 as kbit from it` | 158.3 | 143.5 | 169.2 | 0.91 | 0.85 |
| `select request_id, case when status_code >= 500 then 'err' else 'ok' end as c from it` | 152.3 | 140.7 | 167.7 | 0.92 | 0.84 |
| `select request_id, cast(status_code as varchar) as s, cast(bytes as float) as f from it` | 179.0 | 151.2 | 186.6 | 0.84 | 0.81 |
| `select lower(method) as m, upper(region) as r, split_part(path, '/', 5) as id from it` | 348.8 | 178.6 | 228.4 | 0.51 | 0.78 |
| `select request_id, user_agent like '%Firefox%' as ff from it` | 201.7 | 142.7 | 171.5 | 0.71 | 0.83 |
| `select request_id, bytes * 8 / 1024 as kbit, case when status_code >= 500 then 'err' else 'ok' end as c from it` | 182.8 | 154.1 | 189.9 | 0.84 | 0.81 |

Before, logq was behind DuckDB on the string functions and on the projected `LIKE`; it is
now ahead on all seven. With twelve workers the scan dominates, so the kernels show less
here than on one thread.

### 1 GB JSONL, one thread: the cost of an expression

Each expression query against the plain projection of the columns it reads (`request_id,
bytes` for the arithmetic, `method, region, path` for the string functions, and so on).

| Expression | base: plain | base: expression | cost | new: plain | new: expression | cost |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `bytes * 8 / 1024` | 958.3 | 1,144.1 | +19% | 979.2 | 1,008.2 | +3% |
| `case when status_code >= 500 …` | 963.1 | 1,101.2 | +14% | 967.7 | 990.1 | +2% |
| two `cast`s | 1,052.4 | 1,342.5 | +28% | 1,059.5 | 1,140.1 | +8% |
| `lower`, `upper`, `split_part` | 1,168.8 | 2,407.5 | +106% | 1,173.9 | 1,339.8 | +14% |
| `user_agent like '%Firefox%'` | 1,050.4 | 1,381.6 | +32% | 1,056.1 | 995.6 | −6% |
| arithmetic and `case` together | — | 1,317.7 | | — | 1,085.5 | |

The `LIKE` query is now cheaper than projecting `user_agent`: a boolean column is less to
write than the string it replaces. What remains for the string functions is the output
itself (three new strings per row) and `split_part` over a column with a distinct value in
every row. Plain projections are unchanged (within 1% in every pair).

### 1 GB ELB, default threads

| Query | base | new | new / base |
| --- | ---: | ---: | ---: |
| `select elb_status_code, sent_bytes from it` (no expression) | 137.4 | 139.1 | 1.01 |
| `select elb_status_code, sent_bytes * 8 / 1024 as kbit from it` | 7,743.8 | 223.0 | 0.029 |
| `select sum(sent_bytes * 8) as bits from it` | 7,099.1 | 194.9 | 0.027 |
| `select upper(user_agent) as agent, backend_processing_time * 1000.0 as ms from it` | 8,536.7 | 235.5 | 0.028 |
| `select elbname, case when elb_status_code = '200' then 'ok' else 'other' end as c, cast(elb_status_code as int) as code from it` | 7,875.2 | 241.4 | 0.031 |

DuckDB has no reader for this format. The computed projection costs about 85 ms more than
the plain one although its expression is cheap: the row-compatible scan checks every field
of every line — a timestamp, two hosts, three floats, two integers and the request — where
the lenient scan parses the two fields it was asked for. That is the price of the row
reader's errors.

Peak RSS of the JSONL queries is unchanged (16–17 MiB). The ELB projection goes from 8 MiB
on the single-threaded row pipeline to 32 MiB with twelve scan workers.

## A defect in the base

A differential run of the two binaries over random, partly corrupted ELB files found queries
whose answers differed — and the base was the one in the wrong. For a computed projection
**over a filter or a join** on a fixed-format *file*, the base ran the filter subtree on the
lenient batch scan, pruned to the subtree's own columns, and evaluated the row `Map` above
it on rows that no longer had the projection's other columns. Every expression over such a
column was NULL:

```text
$ logq query --table it:elb=one.log "select received_bytes + 1 as n from it where elb_status_code = '200'"
{"n":null}          # base, from a file
{"n":1}             # base, from stdin; and this branch, from either
```

Those queries now return the values. Everything else about them is as before: over a filter
the source is still read by the lenient scan (quotes stripped, blank lines skipped), and directly
under a computed projection by the row reader, because that is what each plan shape got in
the base. Two readers with different values for the same file is a wart this work keeps
rather than resolves; unifying them would change existing answers and was not attempted.

## Verification

- **Kernels against the row evaluator** (`batch_kernels.rs` tests): each kernel and the
  bound row evaluator on the same batch under four selections — the same first failing row
  and error, the same value (floats by bits) in every active row before it, MISSING in
  inactive rows. Strings: plain and dictionary columns with empty strings, text beyond ASCII,
  bytes that are not UTF-8, NULL and MISSING; `split_part` for ten delimiters and nine
  indexes from `i64::MIN` to `i64::MAX`. `CAST`: every pair of source and target type, and
  twenty doubtful strings. Arithmetic: overflow in any row or none over 150-row columns,
  division by zero, `i64::MIN / -1`, stale data in absent rows, float results by bits.
  `CASE`: 26 shapes over 12 random tables, including values and conditions that fail only
  where they are reached. Two deliberate defects — evaluating a branch on rows that do not
  take it, and letting the overflow scan see absent rows — each fail these tests.
- **Pipelines against each other** (`tests/batch_expressions.rs`): every kernel's queries
  through the CLI against the stdin row pipeline, byte for byte including the rows printed
  before an error, at 1 and 4 threads, with the failing row at batch boundaries; an overflow
  and a failing cast in either order across SELECT-list positions; fixed formats against the
  row reader over 25 kinds of bad line and a 17 MiB file through the parallel workers.
- **Differential run against the base binary**: 1,200 random ELB files (0–2,500 lines, up to
  half of them corrupted in 20 ways, plain and gzip) × 6 of 29 query shapes × 1 and 4
  threads; 0 differences in output, error text or exit status (one shape uses `<>`, which
  neither binary parses, and fails identically). 750 files ran before the
  kernels existed and 450 on the final binary. Queries over a filter carried
  `(c is null or c is not null)` conjuncts for the projected columns so that the base read
  them.
- **Lean** (`lean/Logq/Kernel.lean`, 7 theorems in the axiom audit, 244 in all):
  `frontier_eq_rowMajor` — evaluating a list of evaluations one after another over the rows
  before the first failure found so far ends where row-by-row evaluation ends;
  `truthColumn_spec`, `caseColumn_spec` and `arithColumn_spec` — conditions, `CASE` on
  selection masks and the checked `Int64` kernel keep that contract and give every row the
  row evaluator's value. The string, `CAST` and float kernels and the merge of `CASE`
  branches are tested, not modelled.
- `./scripts/verify.sh`: all proofs, and `cargo test --all-features` with the differential
  test required — 400 tables, 8,000 queries and 4,800 join/set-operation queries whose
  projections include arithmetic, `CASE`, `COALESCE`, `NULLIF` and `CAST`, through the row,
  batch and parallel pipelines: 0 divergences.

## After merging `master` (2026-12-05)

While this branch was measured, `master` gained four fixes that make file input fail like
stdin (`d9bce25`, `314f7c5`, `7d842a5`, `28eebe5`); it was merged at `303b171`. Everything
above describes `dd34cea` and `59714bf`. What the merge changes:

- **The lenient fixed-format scan no longer reads an unparseable token as NULL.** In a field
  the query reads it is a `Reader Error` at its row, after the rows before it (`7d842a5`); a
  line that fails to read keeps the complete lines before it (`28eebe5`); and the pushed-down
  WHERE folds constants (`314f7c5`). The row-compatible scan already had the first two — it
  is the row reader — and shares the constructor that folds. The lenient scan still strips
  quotes, skips blank lines, splits tokens its own way and looks only at the fields a query
  reads, so the two readers remain.
- **With the defect fix, the two compose.** A computed projection over a filter now reads its
  own columns, so master's rule applies to them. Over three ELB lines whose second has an
  unparseable `sent_bytes`, `select sent_bytes + 1 as n from it where elb_status_code = '200'`
  gives:

  | Second line's status | `master` from a file | merged, from a file | from stdin |
  | --- | --- | --- | --- |
  | `200` (passes the WHERE) | `null`, `null`, `null` | `13`, then `Reader Error` | `13`, then `Reader Error` |
  | `404` (rejected by the WHERE) | `null`, `null` | `13`, `13` | `13`, then `Reader Error` |

  The last row is master's documented pruning: a projected field of a row the WHERE rejects
  is not parsed.
- **The JSONL scan changed under the six JSONL queries** (`d9bce25`: the complete rows before
  a failed line become a batch of their own). The ELB queries' row-compatible path changed
  only in bookkeeping. The merged binary's output is byte-identical to the timed binary's for
  all nine queries in NDJSON and CSV. Re-timed on one thread, paired, 14 samples each
  (medians in ms):

  | Query | timed `59714bf` | merged | merged / timed |
  | --- | ---: | ---: | ---: |
  | plain projection | 1,105.5 | 1,117.4 | 1.011 |
  | `bytes * 8 / 1024` | 1,031.9 | 1,033.7 | 1.002 |
  | `case when status_code >= 500 …` | 994.6 | 997.2 | 1.003 |
  | two `cast`s | 1,129.2 | 1,121.9 | 0.994 |
  | `lower`, `upper`, `split_part` | 1,361.0 | 1,343.1 | 0.987 |
  | `user_agent like '%Firefox%'` | 1,004.5 | 1,000.6 | 0.996 |
  | arithmetic and `case` together | 1,098.8 | 1,086.7 | 0.989 |

  No query moves by more than 1.3%, in either direction; on the plain projection the base,
  master, timed and merged binaries read 1,060, 1,064, 1,095 and 1,085 ms in one invocation,
  which is that invocation's noise. The default-thread tables above were **not** re-measured:
  two attempts were discarded because the host was busy with other work (load average 7–8;
  the same binary differed by up to 2× between invocations), so those numbers remain those of
  `59714bf`.
- **Checks on the merged tree**: `./scripts/verify.sh` (1,275 tests, 244 theorems), clippy
  with and without `--all-features`, and a differential run of the merged binary against
  master's — 450 random ELB files, 5,400 runs, 0 differences in output, error text or exit
  status. Two tests of this branch that pinned the NULL reading of the lenient scan now pin
  master's rule.

## Not done

- **Budgeted queries** keep the row evaluation of projections; the kernels' columns are not
  charged to the tracker.
- **Functions beyond the three string kernels** (`trim`, `substring`, `concat`, date
  functions, `coalesce`, `nullif`) and **`Mixed` or timestamp operands** have no kernel; an
  expression that contains one is evaluated row by row as a whole.
- **The row-compatible scan validates every field of every line**: 2.2 s of CPU for the ELB
  arithmetic query against 1.3 s for the plain projection on the lenient scan.
- **CLF, Combined and regex formats** still use the row pipeline for every query.
- `time_bucket(…) as t … group by t` over ELB returns `t: null` on both pipelines in the base
  as well, and `group by` on the alias of a `CASE` or of a formula is rejected by the
  planner. Both were noticed here and left alone.
