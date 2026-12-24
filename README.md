# logq — Fast, Formally Verified PartiQL Engine for Server Logs

[![CI](https://github.com/MnO2/logq/actions/workflows/CI.yml/badge.svg)](https://github.com/MnO2/logq/actions/workflows/CI.yml)

**logq** is a Rust command-line query engine for analyzing server logs and semi-structured files using [PartiQL](https://partiql.org/) (a SQL-compatible query language). It runs vectorized, multi-core columnar execution with automatic LZ4 external spilling under `--max-memory`, native gzip/zstd decompression, and a Lean 4 formal verification suite proving core query semantics across row, batch, parallel, and spilled pipelines.

## Performance

Answer-checked end-to-end CLI benchmarks on 1,200,000 log rows (Apple M4 Pro 12-core, warm filesystem cache, median of 5 runs after warmup; identical answers verified against DuckDB 2.0.1; lower is better):

| Workload (1,200,000 rows) | logq (1T) | logq (default) | DuckDB 2.0.1 | logq vs DuckDB |
| --- | ---: | ---: | ---: | ---: |
| JSONL plain (219 MiB): `WHERE status >= 400` + `GROUP BY` + Top-10 | 178.1 ms | **31.0 ms** | 83.5 ms | **2.69× faster** |
| JSONL plain (219 MiB): `SELECT * WHERE status >= 500` (225K NDJSON rows) | 208.4 ms | **52.0 ms** | 397.2 ms | **7.64× faster** |
| `small (5K) LEFT JOIN large (1.2M)` + `GROUP BY` (left-build `BucketJoin`) | 148.5 ms | **30.3 ms** | 88.4 ms | **2.92× faster** |
| JSONL `.gz` (24.8 MiB): `WHERE status >= 400` + `GROUP BY` + Top-10 | 293.7 ms | **114.2 ms** | 429.4 ms | **3.76× faster** |
| JSONL `.zst` (17.3 MiB): `WHERE status >= 400` + `GROUP BY` + Top-10 | 283.5 ms | **102.9 ms** | 319.8 ms | **3.11× faster** |
| CSV plain (108.2 MiB): `WHERE status >= 400` + `GROUP BY` + Top-10 | 105.0 ms | **26.3 ms** | 73.5 ms | **2.80× faster** |
| CSV `.zst` (15.8 MiB): `WHERE status >= 400` + `GROUP BY` + Top-10 | 155.4 ms | **76.8 ms** | 175.1 ms | **2.28× faster** |

Streaming queries use ~8–9 MiB peak RSS on one thread, and `--max-memory` keeps high-cardinality `ORDER BY`, `GROUP BY`, `DISTINCT`, `JOIN`, `INTERSECT`, and `EXCEPT` bounded via LZ4-compressed external spill. See the [benchmark guide](docs/benchmarks.md) and [dated performance reports](docs/README.md#performance-reports) for methodology, historical baselines, and full 1 GiB measurements.

## Supported Log Formats

| Format | Description |
| --- | --- |
| `jsonl` | Newline-delimited JSON (schema-free, nested objects & arrays) |
| `csv` | RFC 4180 comma-separated values with header row & dynamic typing |
| `tsv` | Tab-separated values with header row & dynamic typing |
| `elb` | AWS Classic Elastic Load Balancer access logs |
| `alb` | AWS Application Load Balancer access logs (all 36 fields; those that a line from before does not have are `NULL`) |
| `s3` | AWS S3 access logs (all 27 fields; typed `time` timestamp and numeric status/bytes/latency fields) |
| `squid` | Squid proxy native format (typed epoch `timestamp` and numeric `elapsed`/`bytes` fields) |
| `clf` | Common Log Format (Apache / nginx) |
| `combined` | Combined Log Format with referer and user-agent fields |
| `regex` | User-defined named-capture regex from a TOML format file |

## Installation

Prebuilt binaries for Apple Silicon and Intel macOS, x86-64 musl Linux, and x86-64 Windows are attached to each [GitHub Release](https://github.com/MnO2/logq/releases):

```bash
curl --proto '=https' --tlsv1.2 -LsSf \
  https://github.com/MnO2/logq/releases/latest/download/logq-installer.sh | sh
```

```powershell
powershell -ExecutionPolicy Bypass -c "irm https://github.com/MnO2/logq/releases/latest/download/logq-installer.ps1 | iex"
```

Or build from crates.io (requires Rust 1.85+):

```bash
cargo install logq
```

## Quick Start

```bash
# Query ELB logs
logq query 'select timestamp, backend_processing_time from it limit 3' \
  --table it:elb=access.log

# Query JSONL logs with nested paths
logq query 'select e.f.g, d[0] from it where a > 1' \
  --table it:jsonl=data.jsonl

# Query CSV / TSV (plain, .gz, or .zst)
logq query 'select service, count(*) as n from it where status >= 500 group by service order by n desc' \
  --table it:csv=events.csv.zst

# Read from stdin
cat access.log | logq query 'select count(*) from it' --table it:elb=stdin

# Query a sharded mix of plain, .gz, and .zst logs (quote globs so logq expands them)
logq query 'select count(*) from it' --table 'it:alb=logs/*'

# Output as JSON, newline-delimited JSON, or CSV
logq query 'select * from it limit 5' --table it:jsonl=data.jsonl --output json
logq query 'select * from it limit 5' --table it:jsonl=data.jsonl --output ndjson
logq query 'select * from it limit 5' --table it:jsonl=data.jsonl --output csv

# Skip malformed/truncated lines while reporting skipped count on stderr (default: --on-error fail)
logq query 'select count(*) n from it' --table it:jsonl=live.jsonl --on-error skip

# Join tables across formats by repeating --table
logq query 'select a.name, b.value from a join b on a.id = b.aid' \
  --table a:csv=users.csv --table b:jsonl=events.jsonl.gz
```

Each query needs at least one `--table name:format=path` mapping. Table names must be unique; use SQL aliases in the query when a shorter name is useful. Commas separate files within one mapping, so literal filenames containing commas are unsupported. Shell quoting keeps the mapping as one argument while logq expands `*`, `?`, and `[` globs.

## Compressed, Sharded, and Parallel Inputs

Gzip (`.gz`) and Zstandard (`.zst` / `.zstd`) inputs are supported for **every** input format — both files and `stdin` — detected by extension or magic bytes (`1f 8b` for gzip, `28 b5 2f fd` for zstd). Multi-member gzip and multi-frame zstd streams are decoded seamlessly, with truncation or corruption reported as errors.

A table mapping may combine globs and comma-separated paths across plain, `.gz`, and `.zst` files; paths are sorted and deduplicated before scanning. Use `ORDER BY` when result order matters.

```bash
# Glob across compressed shards (quote the argument so logq expands it)
logq query 'select count(*) from it' --table 'it:alb=logs/2026-12-*.log.zst'

# Mix plain, gzip, and zstd shards in one table
logq query 'select * from it limit 20' \
  --table 'it:jsonl=logs/part-1.jsonl,logs/part-2.jsonl.gz,logs/part-3.jsonl.zst'
```

Files are read through bounded per-worker windows (`FileRangeReader`), never memory-mapped. Use completed files for queries; modifying a file during execution yields unspecified rows.

### Thread Controls

`query` and `explain` accept `--threads N`: `0` (default) uses all available CPU cores, `1` runs sequentially, and larger values cap worker parallelism. Plain files `>= 16 MiB` (`>= 2 MiB` for CSV/TSV), single compressed `.gz`/`.zst` files (via record-aligned `ChunkedStream`), multi-file shards, and standard input of every format (read once by a framer thread, parsed by the workers; `< file` redirection runs as fast as the file) all run in parallel on eligible batch queries while preserving exact sequential semantics and error ordering.

```bash
logq query 'select count(*) from it' --table it:jsonl=data.jsonl.zst --threads 4
logq explain 'select count(*) from it' --table it:jsonl=data.jsonl.zst --threads 4
```

## User-Defined Regex Formats

Use `regex` for custom line-oriented logs. Supply a TOML file with a Rust regex containing named capture groups (`types` accepts `int`, `float`, and `datetime:<chrono format>`, where offset-less formats default to UTC; untyped captures are strings). See [examples/formats/nginx-combined.toml](examples/formats/nginx-combined.toml):

```bash
logq query 'select path, status, body_bytes_sent from it where status >= 500' \
  --table 'it:regex=/var/log/nginx/access.log' \
  --format-file examples/formats/nginx-combined.toml
```

```toml
pattern = '^(?P<timestamp>\S+) (?P<status>\d{3}) (?P<message>.*)$'

[types]
status = "int"
timestamp = "datetime:%+"
```

Every capture must have a unique name. Non-matching lines or unparseable typed captures stop the query with a descriptive error. Standard Apache/nginx logs are built in via `clf` and `combined` without needing a format file.

## SQL Feature Reference

String literals use single quotes (`'500'`) as in PartiQL; double quotes (`"500"`) are also accepted. `''` is the empty string. Embedded quotes are doubled (`'it''s'`), and backslashes are literal characters (so `'\d+'` passes straight to `regexp_like`). Multiline queries, SQL comments (`-- ...` and `/* ... */`), and an optional trailing `;` are supported.

### SELECT, Projection, and CTEs (`WITH`)

```sql
-- Column selection, aliases (with or without AS), expressions, star, DISTINCT, SELECT VALUE
select timestamp, backend_processing_time as bpt from it
select sent_bytes + received_bytes total from it
select * from it limit 10
select distinct elb_status_code from it
select value {'status': elb_status_code, 'time': backend_processing_time} from it

-- Non-recursive Common Table Expressions (WITH)
with errors as (
    select service, latency from it where status >= 500
)
select service, count(*) as err_count, avg(latency) as avg_lat
from errors
group by service
order by err_count desc
```

A column without an alias takes the last name of its path (`select n.x` returns `x`). Any other expression is named by its position in the `SELECT` list: `select upper(service), count(*)` returns `_1` and `_2`. Of several columns with one name, a row holds the last: `select a.id, b.id` returns only `b.id`, and `select a.id as a_id, b.id` returns both.

### Filtering and Predicates

```sql
select * from it where backend_processing_time > 1.0
select * from it where status <> 200 and status != 204
select * from it where user_agent like '%Chrome%'
select * from it where user_agent ilike '%chrome%'
select * from it where backend_processing_time between 0.1 and 0.5
select * from it where elb_status_code >= 500                      -- elb, alb: see below
select * from it where elb_status_code in (500, 502, 503)          -- or in ('500', '502', '503')
select * from it where user_id in (select id from vip_users)
select * from it where exists (select 1 from alerts where severity = 'high')
select * from it where c is null or d is missing

-- Searched and simple CASE expressions
select case when elb_status_code = '200' then 'ok'
            when elb_status_code = '500' then 'error'
            else 'other' end as status,
       case elb_status_code when '200' then 1 else 0 end as is_ok
from it
```

The status codes of `elb` and `alb` logs (`elb_status_code`, `backend_status_code`, `target_status_code`) are text, because `-` stands where there was no response. Beside a number that the query writes, they compare as numbers (`=`, `<>`, `<`, `<=`, `>`, `>=`, `[NOT] IN`, `[NOT] BETWEEN` and `CASE ... WHEN`), and `-` is `NULL`: neither `= 200` nor `<> 200` returns it. This also holds behind a CTE, a subquery in `FROM`, a set operation or a join. They stay text everywhere else, so `= '200'` works too, and results print as before. To compare one with a column of numbers or with the result of a subquery, write `cast(nullif(elb_status_code, '-') as int)`.

Operator precedence (loosest to tightest, all left-associative except prefix unary `-`/`+`): `OR`; `AND`; `NOT`; `=`, `!=`, `<>`; `<`, `<=`, `>`, `>=`; `IS`, `[NOT] LIKE`, `[NOT] ILIKE`, `[NOT] IN`, `[NOT] BETWEEN`; `+`, `-`, `||`; `*`, `/`, `%`; unary `-`, `+`.

### Aggregation, Grouping, and HAVING

```sql
-- Standard and DISTINCT aggregates
select count(*), count(distinct user_id), sum(sent_bytes), avg(latency),
       min(latency), max(latency)
from it

-- GROUP BY columns, arbitrary expressions, time buckets, SELECT aliases, or 1-based ordinals
select time_bucket('5m', timestamp) as bucket, service,
       count(*) as n, round(sum(sent_bytes) * 1.0 / count(*), 2) as avg_bytes
from it
group by 1, service
having count(*) > 10 and sum(sent_bytes) > 100000

-- GROUP BY without aggregates (distinct keys)
select service, region from it group by service, region

-- Exact and approximate percentiles & HyperLogLog distinct count
select percentile_disc(0.95) within group (order by latency) as p95,
       approx_count_distinct(user_agent) as approx_ua
from it
```

A name in `GROUP BY` is the `SELECT` item with that alias (`select lower(host) as h ... group by h`). It is the input's column if there is no such item, if an item of that name reads the column itself (`select v + 1 as v ... group by v` groups by the input's `v`), or if the format has fixed columns and one is called so. No other part of the query matters. Write `group by it.v` to mean the input's column in any case.

`HAVING` supports aggregate aliases and aggregate calls — including aggregates omitted from `SELECT` (e.g., `select category from it group by category having sum(score) > 25`). Outside an aggregate, a name in `HAVING` is a `GROUP BY` key first and an output column second; any other column is an error, because a group has no single value for it. `SELECT`, `HAVING`, and `ORDER BY` recognize a `GROUP BY` expression whatever the case of its function names, and with or without the table before its columns (`group by upper(host) having UPPER(it.host) != 'DB'`). See [tests/conformance/README.md](tests/conformance/README.md) for executable PartiQL examples.

### ORDER BY, LIMIT, and OFFSET

```sql
-- ASC is the default sort direction; NULLS FIRST / NULLS LAST, 1-based ordinals,
-- arbitrary expressions, and aggregates are supported
select service, latency from it order by service, latency desc nulls last limit 20 offset 40
select service, sum(bytes) as total from it group by service order by count(*) desc limit 10

-- An expression of GROUP BY
select time_bucket('5m', timestamp), count(*) from it
group by time_bucket('5m', timestamp)
order by time_bucket('5m', timestamp)
```

`ORDER BY` accepts columns, output aliases, 1-based ordinals, and arbitrary expressions (including aggregates such as `ORDER BY count(*) DESC` and `ORDER BY a + b`). A bare column name resolves to an output column when the `SELECT` list has one by that name and otherwise to an input column (`select service from it order by latency desc`), while non-aggregate, non-`DISTINCT` expressions (`order by a + 0`, `order by s * 2`) resolve input columns first and fall back to `SELECT` aliases, as in DuckDB. A grouped query also sorts by the expressions of `GROUP BY`, alone or inside a larger one (`group by upper(host) order by upper(host) || ':'`), selected or not. Inside an expression, a `GROUP BY` key comes before an output column of the same name. `SELECT DISTINCT` sorts by what it returns: its columns, and its expressions alone or inside larger ones (`select distinct lower(host) from it order by lower(host) || ':'`). In a grouped query it can use other keys and aggregates only if it returns every `GROUP BY` key. Any other column reference under `DISTINCT` or an aggregate must resolve to an output column, a `GROUP BY` key, or an aggregate, and `ORDER BY` over set operations or parenthesized queries validates keys against the branch output columns (accepting left-branch names or 1-based ordinals). `ORDER BY ... LIMIT k [OFFSET m]` uses a bounded top-N heap (`k + m` candidates, parallelized per worker for `k + m <= 16,384`, spilling worker, batch, and row top-N heaps to external merge sort if `--max-memory` fills). `LIMIT k OFFSET m` without `ORDER BY` stays demand-driven and stops scanning after `m + k` rows (except for dynamic-wildcard set operations that must probe branch schema homogeneity; see below).

### JOINs, Subqueries, and Set Operations

```sql
-- INNER, LEFT [OUTER], RIGHT [OUTER], FULL [OUTER], CROSS, and comma joins
-- (with optional AS aliases, ON residuals, or USING (col1, ...)); as in SQL, a JOIN binds tighter
-- than a comma: `a, b RIGHT JOIN c ON ...` is `a, (b RIGHT JOIN c ON ...)`
select req.path, rt.service
from requests req
left join routes as rt
  on req.route_id = rt.id and req.status >= rt.min_status
select * from requests join routes using (route_id)

-- Derived tables in FROM / JOIN, plus full-query scalar, IN, and EXISTS subqueries (non-correlated)
select sub.service, sub.n from (select service, count(*) as n from it group by service) as sub where sub.n > 10
select * from it where sent_bytes > (select avg(sent_bytes) from it)
select * from it where sent_bytes = (select sent_bytes from it order by sent_bytes desc limit 1)
select * from it where route_id not in (select id from ignored_routes)

-- Set operations (DISTINCT default — deduplicating UNION, INTERSECT, and EXCEPT — or ALL)
select a from t1 union select a from t2
select a from t1 union all select a from t2
select a from t1 intersect select a from t2
select a from t1 except select a from t2
```

Subqueries are not correlated: each is evaluated once, before the outer query, and any qualified reference to an outer `FROM` alias not rebound inside the subquery is rejected statically at planning time (unqualified columns always resolve to the subquery's own table). A scalar subquery must return one column and at most one row (no row is `NULL`); a second row, or several columns, is an error. Set operations (`UNION`, `INTERSECT`, `EXCEPT`) compare and align branches positionally, keeping the left branch's column names (so `SELECT id ... EXCEPT SELECT rid ...` compares by position and allows `ORDER BY id` or `ORDER BY 1`). `FULL [OUTER] JOIN` is supported for both equi-joins (vectorized batch & row pipelines with Grace Hash Join spill) and non-equi conditions. Single-read standard input streams directly with zero disk I/O; when a query reads a stdin table more than once (set operations, repeated CTEs, self-joins, or subqueries), logq automatically spools stdin once to an anonymous temporary file in `TMPDIR` (preserving gzip/zstd bytes for transparent decompression on every read) and cleans it up on completion. Note that when a set operation pairs a known-width branch with a dynamic `SELECT *` branch whose column names differ (for example `SELECT x FROM it UNION ALL SELECT * FROM b LIMIT 3` where `b` is an open `stdin` pipe), logq must read the dynamic branch until EOF or a disagreeing schema (spilling once its 2 MiB probe buffer fills) before deciding whether to rename columns positionally, so it will wait on an unclosed pipe; project explicit columns (such as `SELECT k FROM b`) or use matching schemas when streaming from `tail -f`.

### JSONL Nested Data

For JSONL objects such as `{"a": 1, "b": "hello", "d": [0, 1, 2], "e": {"f": {"g": 1}}}`:

```sql
select e.f.g, d[0] from it              -- nested path & array index
select it['@timestamp'], headers['x-forwarded-for'] from it -- bracketed string keys
select d[*] from it                     -- array wildcard
select e.* from it                      -- object wildcard
select it.id, tag, idx from it, it.tags as tag at idx              -- lateral unnest (inner)
select it.id, tag from it left join it.tags as tag on true         -- lateral unnest (left)
select x, count(*) from it group by d[0] as x
```

### Type Casting and Functions

```sql
select cast(elb_status_code as int), 'status: ' || elb_status_code from it
select coalesce(c, 0), nullif(a, 0) from it
select time_bucket('5m', ts) as bucket, count(*) as n from it group by bucket   -- JSONL/CSV string timestamps
select cast(ts as timestamp) as t, try_cast(ts, 'timestamp') as maybe from it
```

`CAST` targets are `int`/`integer`, `float`, `varchar`/`string`, `boolean`/`bool`, and `timestamp` (alias `datetime`). The date and time functions and `CAST(x AS TIMESTAMP)` read ISO 8601 / RFC 3339 text: `YYYY-MM-DD`, optionally followed by `T` (or `t`, or a space) and `hh:mm:ss` with an optional `.` fraction, then an optional offset `Z`, `+hh:mm`, `+hhmm` or `+hh` (or `-`), possibly after a space, so logq's own output (`2026-07-11 00:05:00 +00:00`) reads back. Without an offset a timestamp is UTC; a date alone is its midnight. Leap seconds (`23:59:60`) and a comma before the fraction are rejected, as in DuckDB. Text that is not a timestamp is an error in row order (`Type Mismatch` for a cast, `Invalid Arguments` for a function); `try_cast` gives `NULL` instead. Timestamps keep their offset: grouping compares instants and `time_bucket`, `date_trunc`, and `date_part` work on the timestamp's own clock, while DuckDB's `::timestamp` drops the offset, so the two agree whenever a column uses one offset throughout. `date_trunc`, `date_add`, `date_diff`, and `date_part` accept both singular and plural unit names case-insensitively: `date_trunc` and `date_add` accept `second`, `minute`, `hour`, `day`, `week` (ISO Monday), `month`, `quarter`, and `year`; `date_part` also accepts `millisecond` (`0..999`, matching `millisecond()`), `dow`/`dayofweek` (0=Sunday..6=Saturday), `isodow`/`day_of_week` (1=Monday..7=Sunday), `doy`/`dayofyear`/`day_of_year` (1..366), and `epoch`. `date_diff` accepts `second`, `minute`, `hour`, `day`, and `week` and measures **elapsed whole units** truncated toward zero (unlike DuckDB's calendar-boundary count).

**Scalar functions (142 built-ins):** `url_host`, `url_port`, `url_path`, `url_fragment`, `url_query`, `url_extract_parameter`, `url_path_segments`, `url_path_bucket` (all accepting both `HttpRequest` and plain URL strings), `cidr_match`, `is_private_ip`, `host_name`, `host_port` (accepting `Host` and `'host:port'` strings), `time_bucket`, `date_part`, `date_trunc`, `date_add`, `date_diff`, `from_unixtime` (accepting integer or float Unix seconds), `to_unixtime`, `now`, `upper`, `lower`, `char_length`/`length`, `substring`/`substr`, `trim`, `split_part`, `regexp_like`, `array_length`/`cardinality`, `abs`, `round`, `floor`, `ceil`, plus math, bitwise, string, regex, array, map/object, JSON, and formatting functions — see [docs/functions.md](docs/functions.md) for the complete reference.

**Aggregate functions:** `count(*)` / `count([distinct] expr)`, `sum([distinct] expr)`, `avg([distinct] expr)`, `min(expr)`, `max(expr)`, `first(expr)`, `last(expr)`, `percentile_disc(p) within group (order by expr)`, `approx_percentile(p) within group (order by expr)`, `approx_count_distinct(expr)`.

## Output Formats

Select output mode with `--output`:

- **`table`** (default) — aligned ASCII table with column headers and heterogeneous column union (spills buffered rows to temporary files under `--max-memory`); control characters in a value are shown as escapes (`\t`, `\u001b`), a line feed as a new line of the cell
- **`csv`** — RFC 4180 comma-separated values without header row by default (pass `--header` to emit a column-name header row, which changes nothing else; `NULL`/`MISSING` serialize as empty fields and nested objects/arrays as compact JSON). Streamed when the query names its columns. When the columns come from the data (`SELECT *` over JSON), every row has one field per column of the whole result, in the order the names first appear, so the rows are written once the last one is read (spilling to temporary files past 16 MiB, or half of `--max-memory`)
- **`json`** — JSON array of objects (written incrementally)
- **`ndjson`** — one JSON object per line (streamed)

JSON and NDJSON encode both `NULL` and explicitly projected `MISSING` as `null`; `SELECT *` omits absent fields. Errors exit nonzero with a diagnostic on stderr (pass `--on-error skip` to skip malformed input lines and report the skipped count on stderr). A client's request that is no request line does not make its line malformed: load balancers log these (`"- http://example.com:80- "`), and `request` holds the text as it is, for which the `url_*` functions are `NULL`. Streaming formats may emit rows before a later input error occurs, so check the exit status before treating output as complete.

## Memory Ceiling and External Spill (`--max-memory`)

Set a soft budget on retained execution state using a byte count or `KiB`/`MiB`/`GiB` suffix:

```bash
logq query 'select request_id, count(*) from it group by request_id' \
  --table it:jsonl=large.jsonl --max-memory 128MiB --output ndjson
```

When `--max-memory` is at least `128 KiB` (use at least `256 KiB` for mixed-type JSON inputs whose heterogeneous columns require larger per-batch buffers), worker parallelism scales to fit the budget (with backpressure on streaming queues) and all five stateful operators spill automatically to LZ4-compressed anonymous temporary files in `TMPDIR` (reclaimed immediately as passes/partitions complete) while preserving exact sequential output order and error semantics:

- **`ORDER BY` (full sort and `ORDER BY ... LIMIT`)** — external k-way merge sort (`sort_spill.rs`, including mid-stream `ColumnTopN` spill on both batch and row pipelines)
- **`GROUP BY` and ungrouped aggregates** — hash-partitioned spill with recursive skew repartitioning, single-group / heavy-key isolation via `ungrouped_spill.rs` (for `COUNT/SUM/AVG(DISTINCT)` and `PERCENTILE_DISC`), lossless HyperLogLog register spill for `approx_count_distinct`, T-Digest centroid spill for `approx_percentile`, and `first_seq` order restoration
- **`DISTINCT`** — hash-partitioned spill on both batch (`batch_distinct.rs`) and row (`stream/setop.rs`, including `SELECT DISTINCT *`) pipelines, restoring exact first-occurrence order
- **`HashJoin` (`INNER`/`LEFT`/`RIGHT`/`FULL OUTER`, with or without `LIMIT`)** — unified Grace Hash Join (`grace_join.rs`) for both batch and row pipelines using single-file multiplexed spill writers, preserving `(left_seq, match_idx)` order, unmatched right-row arrival order, and earliest residual error
- **`INTERSECT` / `EXCEPT`** — hash-partitioned spill on both batch (`batch_setop.rs`) and row (`stream/setop.rs`, sharing `setop_spill.rs`) pipelines, preserving exact left order, `EXCEPT`/`INTERSECT` deduplication, dynamic schema positional matching, and `ALL` multiset counts

Streaming queries whose per-batch footprint fits in memory still run under budgets below `128 KiB`; stateful operators that need to spill below `128 KiB`, single join keys whose matching build rows alone exceed `--max-memory`, and non-equi joins stop cleanly with `query exceeded memory budget (--max-memory)`. Prefer `--output ndjson` or `csv` for large streaming outputs because `table` must inspect all rows to compute aligned column widths.

## Other Commands

```bash
# Inspect planned pipeline (batch vs row), threads, hash-join build side, and memory budget
logq explain 'select service, count(*) from it group by service' --table it:jsonl=app.jsonl

# Run the query and show the operators that actually ran (parallel sources, worker stages,
# top-N or full sort, row fallbacks), with the row count and elapsed time
logq explain --analyze 'select service, count(*) from it group by service' --table it:jsonl=app.jsonl

# Inspect built-in schema for elb, alb, s3, squid, clf, combined, or a custom --format-file
logq schema elb
logq schema combined
logq schema regex --format-file examples/formats/nginx-combined.toml
```

## Numeric Semantics and Compatibility

- Runtime integers are signed 64-bit (`Int64`) and floating-point values are IEEE 754 binary64 (`Float64`).
- Equality, hashing, grouping, joins, and ordering unify `Int64` and `Float64` exactly without rounding `i64` through `f64` (`1 = 1.0`, `0 = 0.0 = -0.0`, `9007199254740993 > 9007199254740992.0`).
- Integer-only `SUM` accumulates in exact checked `i128` and finalizes to checked `Int64`; mixed/float `SUM`, `AVG`, and `AVG(DISTINCT)` use exact order-independent Kulisch binary64 summation (`Float64`), returning identical bits regardless of thread count, shard layout, or `--max-memory` spill.
- Integer arithmetic uses checked operations (overflow is an explicit error in debug and release builds). JSON integers outside `i64::MIN..=i64::MAX` and non-finite floats return range errors even inside pruned fields.
- Excluded from the PartiQL subset: correlated subqueries, window functions, `PIVOT`, Ion literals, bag literals (`<<>>`), and `LIKE ... ESCAPE`.

## Formal Verification (Lean 4)

Core query semantics are formalized and machine-checked in Lean 4 (`lean/`, **374 audited theorems** using standard axioms only): three-valued Kleene logic and predicate evaluation (including error-preserving constant folding and short-circuit/two-valued splitting), batch bitmap evaluation, exact `Int64`/`Float64` comparison, unary negation, `%` modulo, `NULLS FIRST`/`NULLS LAST` ordering, and key encoding, `LIKE`/`ILIKE`, parallel & spilled aggregation (`GROUP BY`) with order-independent exact float summation (`ExactSum`), `HAVING` hidden-aggregate rewriting & group-key pushdown (including `COUNT(*)`/`COUNT(expr)` vs numeric constants), `DISTINCT`, stable sorting, top-N & mid-stream `ColumnTopN` spill, `ORDER BY` on input columns, left-build (`INNER`/`LEFT`), parallel `FULL OUTER JOIN` probe, and Grace Hash Join, join pure-prefix semi-filter pushdown with fallible residuals, `ColumnScope` / unmatched `LEFT`/`RIGHT`/`FULL` JOIN shadowing & 3-table chained joins, set operations (positional alignment, `EXCEPT` deduplication, `UNION ALL` `LIMIT` pushdown & `INTERSECT` precedence), nested JSON projection pruning, and vectorized column kernels (`DictUtf8`, `CAST`, `CASE` branch merging).

The Lean model also compiles to a reference executable (`logq-model`). A randomized differential test (`tests/lean_differential.rs`) runs generated single-table (including `ILIKE`, unary `-`, `%`, `NULLS FIRST`/`NULLS LAST`, `ORDER BY` expressions/aliases & 1-based ordinals, `FROM it [AS] t` aliases, compound aggregates with `HAVING` aliases, and `SELECT VALUE ... ORDER BY`), `HAVING`, `SELECT * [FROM it [AS] t]` (mixed clean/dirty JSONL, byte-exact against the row oracle), fixed-format file/stdin/shards parity, 2- and 3-table chained join (including bare-column `RIGHT JOIN` and `FULL OUTER JOIN`), CTE, subquery, and heterogeneous-column set-operation queries across row, batch, parallel, and forced-spill pipelines and requires every pipeline to match the Lean reference interpreter identically. In addition, [`scripts/duckdb_diff_fuzz.py`](scripts/duckdb_diff_fuzz.py) runs randomized SQL differential fuzzing directly against DuckDB across row, batch, parallel, and spill pipelines. See [docs/verification.md](docs/verification.md).

```bash
./scripts/verify.sh   # lake build (374 proofs + axiom audit) + full test suite + Lean differential test
```

## Development

```bash
cargo build --release --locked
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --all-features
python3 -m unittest discover -s scripts/bench_e2e -p 'test_*.py'
./scripts/verify.sh
```

See [docs/README.md](docs/README.md) for the documentation index, [docs/architecture.md](docs/architecture.md) for internals, and [CONTRIBUTING.md](CONTRIBUTING.md) for repository layout and release workflow.

## License

Apache-2.0 OR BSD-3-Clause
