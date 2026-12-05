# A batch scan for `clf`, `combined` and custom regex formats (2026-12-05)

Tables of the regex formats — the built-in `clf` and `combined`, and `--format-file`
definitions — were the last file inputs read by the row reader: one thread, and a record of
every capture per line before the query had looked at one. This report gives the profile that
located the cost, what the row reader does with a line (the scan must do the same), the scan
that replaced it for files, and paired measurements. Commits `4bacb30`, `8ccb465` and
`379a95c` on `claude/kind-williams-b3f981`; base is master `702e18e`.

**Summary.** Files of these formats now run on the batch pipeline: one match per line, typed
columns only for the captures a query reads, parallel on plain files of 16 MiB or more, with
the filters, projections, GROUP BY, DISTINCT and top-N in the scan workers. Answers, row
order, exit status and errors are those of the row reader, which stdin keeps; two differences
between thread settings that the worker operators have for every format are listed
[below](#found-on-the-way-not-changed).

| 1.07 GB Combined log, 6,067,084 lines | master `702e18e` | new, 12 workers | new, one thread |
| --- | ---: | ---: | ---: |
| `select count(*) …` | 9,128 ms | 105 ms | 717 ms |
| `select path, status, body_bytes_sent … where status >= 500` (303,331 rows) | 9,265 ms | 134 ms | 841 ms |
| `select status, count(*) … group by status` | 10,009 ms | 125 ms | 791 ms |
| `select path, body_bytes_sent … order by body_bytes_sent desc limit 10` | 10,358 ms | 137 ms | 926 ms |

The four queries are 69–87× faster at default threads — 1 GB in 105–137 ms, 8–10 GB/s where
the row reader did 0.1 GB/s — and 11–13× faster on one thread. On the 100 MB log they take
24–29 ms instead of 0.9–1.0 s (15–18 ms when runs follow each other without a pause; see
[the note on timing](#how-the-runs-were-timed)). A custom format, which keeps the regex engine,
is 14–16× faster at default threads and 3× on one thread. The output of the two binaries is
byte-identical in every cell.

## The profile

`select status, count(*) as n from it group by status` over the 1 GB Combined log, sampled
with `/usr/bin/sample` at 1 ms. `logq explain` reported `Execution pipeline: row` with the
fallback reason "dynamic format `combined`": `is_dynamic_format` sent these formats to the row
reader, whose `RegexFormat::parse_line` converts every capture of every line.

| Where the samples are | master `702e18e` (3,974 samples, a 5 s window) | Scan with the regex engine, one thread (2,385, the whole run) | Scan with the tokenizer, one thread (861, the whole run) |
| --- | ---: | ---: | ---: |
| Regex engine (one-pass DFA) | 25.0% | 79.9% | — |
| Allocator: capture strings, cloned names, the record's map | 25.1% | — | — |
| Capture-name lookups and map inserts (SipHash, `LinkedHashMap`) | 17.8% | — | — |
| `memmove`/`memcmp`, cloning names | 8.8% | 0.6% | 1.6% |
| `chrono` parse of the timestamp | 8.0% | — | — |
| `parse_line` itself | 5.2% | — | — |
| Match and conversion in the scan, column building | — | 3.4% | 40.1% |
| Timestamp check | — | 0.9% | 4.3% |
| Line framing, UTF-8 validation, `memchr` | 2.3% | 6.9% | 28.3% |
| `read(2)` | 0.6% | 4.6% | 19.0% |
| Query operators (projection, GROUP BY) | 2.2% | 2.9% | 5.8% |
| Other | 5.1% | 1.0% | 0.8% |

The suspected cause is confirmed: three quarters of the row reader's time is what it does
with the captures — seven strings, ten cloned and hashed capture names, a map and a `chrono`
parse per line, for a query that reads one integer — and a quarter is the match.

The second column is the scan as first built (commit `4bacb30`), which matched with the
pattern and pruned everything else: 80% of what remained was the regex engine. A dedicated
tokenizer was to be written only if the regex itself dominated after pruning; it did, so the
built-in formats got one (commit `8ccb465`; the third column is the final binary). Custom
formats keep the pattern; they gain the pruning and the parallel scan. What is left on one
thread is the tokenizer and the column builders, finding line ends, and reading the file.

## What the row reader does with a line

Pinned first with tests against the stdin row pipeline, which reads through
`Reader::read_record` and `RegexFormat::parse_line`; nothing below was assumed.

| Case | Row reader | Consequence for the scan |
| --- | --- | --- |
| Framing | `read_line`: up to and including `\n`; the last line may lack it; the whole line must be UTF-8 | The same framing; a line that is not UTF-8 fails |
| Before the match | `line.trim_end()`: every trailing Unicode blank goes, CR included | A pattern that needs a blank before its end cannot match one (`h1 200 1.5 w ` fails) |
| The pattern does not match — a blank line included | `Reader Error` at that row; the rows before it are returned first; a LIMIT they satisfy never sees it | The scan ends its batch before the line and raises the error on the next pull |
| A group took no part in the match | NULL | NULL |
| `-` in an `int`, `float` or `datetime` capture | NULL | NULL |
| `-` in a string capture | the string `-` | the string `-` |
| A typed capture does not convert: `٢٠٠` for `\d{3}`, a size beyond `Int64`, `inf`/`NaN`/`1e999`, `31/Feb/2026:…` | `Reader Error` at that row, **whether or not the query reads the capture** | An unread typed capture is still checked; only its value is not built |
| A column the pattern does not capture | MISSING (printed as `null`) | No column; the projection supplies MISSING |
| `SELECT *` | every capture, in the pattern's order | The scan's columns are in the pattern's order |
| A definition file that cannot be used | `Reader Error` before any row | The same error when the scan is built |

The fourth row from the bottom decides how far pruning can go. `select remote_addr from it`
fails on a line whose status is written in Arabic-Indic digits, and `select status from it`
fails on a line dated 31 February. A scan that skipped unread captures would answer where the
row reader fails, so the scan checks every typed capture of every line and skips only the
work that produces a value: the string, the map entry, the `DateTime`.

## The change

- **`RegexBatchScanOperator` (`src/execution/regex_batch_scan.rs`)**. Lines are taken from the
  reader's window (assembled when one crosses windows), matched once, and appended to typed
  column builders — strings, `Int64`, `Float64`, and timestamps as values that keep their UTC
  offset — for the projected captures only. A line that fails ends the batch before it; the
  error is raised on the next pull, after later stages have seen the rows before it.
- **One matcher for both readers of a line (`regex_format.rs`)**. `LineMatcher` trims and
  matches as `parse_line` does and reports capture spans; with no capture to look at (a
  pattern of string captures under `count(*)`) it asks the pattern only whether it matches.
- **The timestamp of the built-in formats**. `10/Oct/2000:13:55:36 -0700` in exactly that
  spelling is decided by position: 26 bytes, a calendar date, a time of day, an offset under a
  day. `chrono` also accepts one-digit numbers, any letter case, blanks, `+hh:mm`, U+2212 as a
  minus and a leap second; those spellings, and every rejection, are still `chrono`'s. A test
  compares the two over every day of twelve years that decide leap days and over single-byte
  mutations.
- **A tokenizer for `clf` and `combined`**. The patterns are anchored and every repetition
  ends at a character its class excludes, so a line has at most one match, found left to
  right. `tokenize_access_log` follows that path over bytes where bytes decide it: quoted and
  bracketed parts hold any text; a `\S+` part is taken only as visible ASCII and a number only
  as ASCII digits. Anything else — a user name beyond ASCII, a control character, Unicode
  digits or blanks — returns the line to the pattern. A test compares its captures with the
  pattern's on 600,000 generated lines, ordinary and odd.
- **Wiring (`types.rs`, `pipeline/planner.rs`, `pipeline/source.rs`)**. Sequentially: one
  file, gzip or plain, and shards one after another through `LazyConcatBatchStream`, with the
  definition compiled once for all of them. In the morsel pipeline: `FileRegex` (ranges of
  one plain file through `FileRangeReader`) and `RegexFiles` (one shard per task, gzip
  included), so every worker operator applies. `batch_support` accepts these sources;
  `explain` reports `batch` for files and `row` for stdin and for a bare `SELECT *`.

Under the rule that decides which reader a fixed-format source keeps
(`Node::fixed_scan_below`), a regex-format source still counts as read on rows, so a plan
that joins one with an ELB table reads the ELB table as before.

## Measurements

| Item | Value |
| --- | --- |
| Host | Apple M4 Pro (8 performance + 4 efficiency cores), 24 GB, macOS 27.0.1 |
| logq | Release builds (rustc 1.97.0): base master `702e18e`, new `379a95c` |
| Data | Combined logs from a seeded generator (rotating addresses, a clock, a skewed status mix, `-` sizes on 304s, six user agents), 177 bytes per line: 104,857,766 bytes / 592,678 lines (SHA-256 `01f3d312…`) and 1,073,741,832 bytes / 6,067,084 lines (`b5242815…`). The generator is not in the repository |
| Timing | hyperfine 1.20.0, output discarded by hyperfine (`-N`). Two rounds per cell, binary order reversed in the second; per round each binary is run once unrecorded, then timed 5 times (the base 3 times on 1 GB); the value is the median of a binary's samples |
| Answers | NDJSON of both binaries compared byte for byte before each cell is timed, at default threads and at `--threads 1`: identical in every cell of every table below |
| Noise | `ps` sampled every 0.25 s during each timed run; a compiler or another session's `logq`/`duckdb` invalidates that run, which is repeated when the machine is quiet again |

### 1.07 GB, 6,067,084 lines

| Query | Threads | Base | New | Speedup | Round medians, base / new |
| --- | --- | ---: | ---: | ---: | --- |
| `select count(*) …` | default (12) | 9,128 ms | 105 ms | 87.2× | 9,152 / 104; 9,109 / 105 |
| `select count(*) …` | 1 | 9,031 ms | 717 ms | 12.6× | 9,179 / 718; 8,977 / 710 |
| `select path, status, body_bytes_sent … where status >= 500` | default (12) | 9,265 ms | 134 ms | 69.0× | 9,241 / 135; 9,287 / 132 |
| `select path, status, body_bytes_sent … where status >= 500` | 1 | 9,351 ms | 841 ms | 11.1× | 9,372 / 839; 9,281 / 843 |
| `select status, count(*) … group by status` | default (12) | 10,009 ms | 125 ms | 80.0× | 10,023 / 125; 9,991 / 125 |
| `select status, count(*) … group by status` | 1 | 10,016 ms | 791 ms | 12.7× | 10,067 / 792; 9,964 / 787 |
| `select path, body_bytes_sent … order by body_bytes_sent desc limit 10` | default (12) | 10,358 ms | 137 ms | 75.5× | 10,624 / 136; 10,255 / 140 |
| `select path, body_bytes_sent … order by body_bytes_sent desc limit 10` | 1 | 10,338 ms | 926 ms | 11.2× | 10,296 / 924; 10,368 / 934 |
| `select min(timestamp), max(timestamp) …` | default (12) | 9,924 ms | 129 ms | 77.1× | 10,039 / 135; 9,834 / 129 |
| `select min(timestamp), max(timestamp) …` | 1 | 10,010 ms | 840 ms | 11.9× | 10,051 / 841; 9,935 / 840 |
| `select count(*) … where user_agent like '%bot%'` | default (12) | 9,941 ms | 124 ms | 80.2× | 9,947 / 123; 9,813 / 125 |
| `select count(*) … where user_agent like '%bot%'` | 1 | 9,935 ms | 824 ms | 12.1× | 9,908 / 825; 9,971 / 823 |

No run had to be repeated. The two round medians of a cell differ by at most 5.0%. The
timestamp query builds a `DateTime` for every row and costs about what the group-by costs: a
timestamp in the usual spelling never reaches `chrono`.

### 104.9 MB, 592,678 lines

| Query | Threads | Base | New | Speedup | Round medians, base / new |
| --- | --- | ---: | ---: | ---: | --- |
| `select count(*) …` | default (12) | 924 ms | 23.8 ms | 38.8× | 919 / 23.3; 1,100 / 24.3 |
| `select count(*) …` | 1 | 914 ms | 91.8 ms | 10.0× | 911 / 92.2; 914 / 91.7 |
| `select path, status, body_bytes_sent … where status >= 500` | default (12) | 931 ms | 25.1 ms | 37.1× | 933 / 25.3; 925 / 25.1 |
| `select path, status, body_bytes_sent … where status >= 500` | 1 | 948 ms | 90.0 ms | 10.5× | 945 / 90.0; 954 / 89.9 |
| `select status, count(*) … group by status` | default (12) | 1,019 ms | 24.8 ms | 41.0× | 1,025 / 21.4; 1,017 / 25.7 |
| `select status, count(*) … group by status` | 1 | 1,087 ms | 101 ms | 10.7× | 1,032 / 99.7; 1,087 / 103 |
| `select path, body_bytes_sent … order by body_bytes_sent desc limit 10` | default (12) | 1,043 ms | 28.7 ms | 36.4× | 1,050 / 28.4; 1,038 / 28.8 |
| `select path, body_bytes_sent … order by body_bytes_sent desc limit 10` | 1 | 1,044 ms | 112 ms | 9.3× | 1,051 / 112; 1,035 / 113 |
| `select min(timestamp), max(timestamp) …` | default (12) | 1,003 ms | 26.9 ms | 37.3× | 991 / 27.4; 1,012 / 26.7 |
| `select min(timestamp), max(timestamp) …` | 1 | 1,004 ms | 107 ms | 9.4× | 1,047 / 109; 998 / 105 |
| `select count(*) … where user_agent like '%bot%'` | default (12) | 999 ms | 26.0 ms | 38.4× | 1,001 / 26.2; 997 / 25.4 |
| `select count(*) … where user_agent like '%bot%'` | 1 | 991 ms | 104 ms | 9.6× | 994 / 103; 990 / 104 |

Thirty single runs of this set were repeated after a sighting. It is the noisy set: two cells'
round medians differ by 18% (the base of `count` at default threads, 919 against 1,100 ms, and
the new binary's group-by, 21.4 against 25.7 ms), and most 25 ms cells spread by 7–24% between
their second-fastest and second-slowest run. None of that is near the size of the effect.

### How the runs were timed

The first attempts timed both binaries in one hyperfine invocation (`--warmup 1 --runs 5`),
the usual way. Over the 1 GB file such an invocation lasts a minute, and with two other
sessions compiling and benchmarking on the machine almost every one was invalidated. The
tables above therefore time every run as its own invocation, validated on its own.

That reads short runs higher than back-to-back runs do, because each starts on a machine that
has been idle for a second. The same final binary, same query (`group by status`, 100 MB):

| | 10 runs back to back | 8 single runs 1.5 s apart |
| --- | ---: | ---: |
| default threads | 16.9 ms (15.8–18.2) | 16.0–32.9 ms, median 25.3 |
| one thread | 77.9 ms (75.7–81.9) | 92.0–102.9 ms, median 101.8 |

The base's runs of a second or more do not notice. So the 100 MB table understates the new
binary by a third against the usual protocol. The one complete set timed that way (binary
`8ccb465`, which differs from the final one only in how the plan builds its scan; three
invocations repeated after sightings) gave, base → new:

| 104.9 MB, both binaries per invocation | default threads | one thread |
| --- | ---: | ---: |
| `count(*)` | 901 → 14.7 ms (61×) | 902 → 72.3 ms (12.5×) |
| filter | 921 → 18.1 ms (51×) | 913 → 84.5 ms (10.8×) |
| `group by status` | 992 → 16.4 ms (60×) | 982 → 80.9 ms (12.1×) |
| top-N | 1,005 → 17.4 ms (58×) | 1,016 → 92.1 ms (11.0×) |

and, for the one 1 GB cell that completed, `count(*)` at default threads 9,210 → 96.6 ms.

### The file of the original observation

The task started from 1,251 ms for `group by status` over a 100 MB Combined log of 848,086
shorter lines (124 bytes each). On that file: master 1,240 ms at default threads and 1,229 ms
on one thread; new 27.5 ms and 102 ms (45× and 12×), timed like the tables above.

### A custom format

The `combined` definition written as a `--format-file` — the same pattern and types — is
matched by the regex engine, since the tokenizer belongs to the built-in formats. 1 GB:

| Query | Threads | Base | New | Speedup |
| --- | --- | ---: | ---: | ---: |
| `select count(*) …` | default (12) | 8,956 ms | 634 ms | 14.1× |
| `select count(*) …` | 1 | 8,921 ms | 2,859 ms | 3.1× |
| `select status, count(*) … group by status` | default (12) | 9,838 ms | 667 ms | 14.7× |
| `select status, count(*) … group by status` | 1 | 9,921 ms | 3,019 ms | 3.3× |
| `select path, status, body_bytes_sent … where status >= 500` | default (12) | 9,208 ms | 593 ms | 15.5× |
| `select path, status, body_bytes_sent … where status >= 500` | 1 | 9,144 ms | 3,005 ms | 3.0× |

Round medians agree within 2.8%. One thread is 3× faster from pruning alone and 12 workers
add 4.5–5×. Every `--format-file` pattern is scanned this way, whatever it contains: optional
groups, alternations, no anchors.

### Memory

Single `/usr/bin/time -l` runs over the 1 GB file, stdout to `/dev/null`.

| Query | Binary | Peak RSS | Peak footprint |
| --- | --- | ---: | ---: |
| `group by status` | master | 9.1 MiB | 3.0 MiB |
| | new | 13.1 MiB | 6.9 MiB |
| | new, `--threads 1` | 9.1 MiB | 2.9 MiB |
| top-N | master | 9.0 MiB | 2.9 MiB |
| | new | 14.2 MiB | 8.0 MiB |
| | new, `--threads 1` | 9.3 MiB | 3.1 MiB |
| filter (303,331 rows) | master | 9.1 MiB | 3.0 MiB |
| | new | 15.2 MiB | 8.8 MiB |
| | new, `--threads 1` | 9.3 MiB | 3.1 MiB |

The file is read through one window per worker, never mapped. The parallel scan adds 4–6 MiB
of footprint, of which twelve read windows of 264 KiB are 3.1 MiB.

## Found on the way, not changed

Both are properties of the worker operators, visible with JSONL on master, and independent of
this scan; the tests pin them where they hold exactly.

- **A float `SUM`/`AVG` grouped in the scan workers rounds differently from the sequential
  sum.** Each worker adds its own rows and the partial sums are added afterwards, so the last
  digits differ from adding in input order (`358208.8000000019` on stdin and at one thread,
  `358208.8000000002` at four, for a JSONL table on master). Integer sums are exact on both.
- **A parallel `SELECT DISTINCT` prints nothing before a later `Reader Error`.** The row
  pipeline and one thread stream first occurrences and print those before the failing line;
  grouped in workers, DISTINCT returns no row before the error. Exit status and error are the
  same.

## Not done

- **A gzip file of a regex format is scanned on one thread** (decompression and matching
  together; shards run one per worker). JSONL has a parallel gzip pipeline; this scan could
  feed the same one.
- **The WHERE is not pushed into the scan.** Strings of rows the filter drops are still
  copied into their column; what that costs was not measured separately.
- **Stdin keeps the row reader**, as for every format. `parse_line` could use the same
  matcher and stop hashing capture names, without changing what it returns.
- **String captures are not dictionary-encoded.** In single runs, grouping by `method` took
  as long as grouping by `status`, so nothing called for it; it was not measured further.
