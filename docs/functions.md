# Function Reference

Complete reference of built-in scalar functions, aggregate functions, and special SQL expressions in `logq`. All function names are matched case-insensitively. Unless noted otherwise, scalar functions propagate `MISSING` and `NULL` (returning `MISSING` if any argument is `MISSING`, otherwise `NULL` if any argument is `NULL`).

## Arithmetic & Math

Binary operators `+`, `-`, `*`, `/`, `%` and unary `-`, `+` operate on `Int64` and `Float64` (mixing `Int64` and `Float64` widens to `Float64`; integer division truncates toward zero).

| Function | Arity | Description |
| --- | --- | --- |
| `abs(x)` | 1 | Absolute value (`Int64` or `Float64`; `Int64::MIN` overflows). |
| `ceil(x)` / `ceiling(x)` | 1 | Smallest integer `>= x`. |
| `floor(x)` | 1 | Largest integer `<= x`. |
| `round(x[, digits])` | 1–2 | Round `x` to nearest integer or to `digits` decimal places. |
| `trunc(x)` / `truncate(x)` | 1 | Truncate fractional part toward zero. |
| `sign(x)` | 1 | Sign of `x`: `-1`, `0`, `1` (or `NaN` for `NaN`). |
| `sqrt(x)` | 1 | Square root (`Float64`). |
| `power(x, y)` / `pow(x, y)` | 2 | Raise `x` to the power `y` (`Float64`). |
| `mod(x, y)` / `modulus(x, y)` | 2 | Remainder of `x / y` (truncating division; matches `%`). |
| `ln(x)` | 1 | Natural logarithm (`base e`). |
| `log2(x)` | 1 | Base-2 logarithm. |
| `log10(x)` | 1 | Base-10 logarithm. |
| `exp(x)` | 1 | Exponential `e^x`. |
| `sin(x)`, `cos(x)`, `tan(x)` | 1 | Trigonometric functions (radians). |
| `asin(x)`, `acos(x)`, `atan(x)` | 1 | Inverse trigonometric functions (radians). |
| `atan2(y, x)` | 2 | Two-argument arctangent of `y / x`. |
| `cosh(x)`, `tanh(x)` | 1 | Hyperbolic cosine and tangent. |
| `radians(deg)` | 1 | Convert degrees to radians. |
| `degrees(rad)` | 1 | Convert radians to degrees. |
| `pi()` | 0 | Mathematical constant π. |
| `e()` | 0 | Euler's number `e`. |
| `infinity()` | 0 | Positive IEEE 754 infinity (`+Inf`). |
| `nan()` | 0 | IEEE 754 `NaN`. |
| `is_nan(x)` | 1 | `true` if `x` is `Float64::NaN`, else `false`. |
| `is_finite(x)` | 1 | `true` if `x` is finite (not `±Inf` or `NaN`). |
| `is_infinite(x)` | 1 | `true` if `x` is `±Inf`. |
| `rand()` / `random()` | 0 | Uniform pseudorandom `Float64` in `[0.0, 1.0)`. |

## Bitwise

| Function | Arity | Description |
| --- | --- | --- |
| `bitwise_and(a, b)` | 2 | Bitwise AND of two `Int64` values. |
| `bitwise_or(a, b)` | 2 | Bitwise OR of two `Int64` values. |
| `bitwise_xor(a, b)` | 2 | Bitwise XOR of two `Int64` values. |
| `bitwise_not(a)` | 1 | Bitwise NOT (`!a`) of an `Int64`. |
| `bit_count(a)` | 1 | Population count (number of set bits) of an `Int64`. |
| `bitwise_shift_left(a, n)` | 2 | Left shift `a << n`. |
| `bitwise_shift_right(a, n)` | 2 | Arithmetic right shift `a >> n`. |

## String

The binary concatenation operator `||` concatenates two strings (propagating `NULL`/`MISSING`).

| Function | Arity | Description |
| --- | --- | --- |
| `upper(s)` | 1 | Convert string to uppercase (Unicode). |
| `lower(s)` | 1 | Convert string to lowercase (Unicode). |
| `char_length(s)` / `character_length(s)` / `length(s)` | 1 | Number of Unicode scalar values (`char`s) in `s`. |
| `substring(s, start[, length])` / `substr(s, start[, length])` | 2–3 | `length` characters from position `start` (all the rest without a length). Positions count from 1; a negative `start` counts back from the end. Only the part inside the string is returned: `substring('hello', 0, 2)` is `h`, `substring('hello', -3, 2)` is `ll`. A `length` below 1 returns an empty string. |
| `trim(s)` | 1 | Strip leading and trailing whitespace. |
| `ltrim(s)` | 1 | Strip leading whitespace. |
| `rtrim(s)` | 1 | Strip trailing whitespace. |
| `replace(s, from, to)` | 3 | Replace all occurrences of `from` with `to`. |
| `reverse(s)` | 1 | Reverse Unicode characters of `s`. |
| `repeat(s, n)` | 2 | Repeat `s` `n` times (capped at 16 MiB). |
| `lpad(s, size[, pad])` | 2–3 | Left-pad `s` to `size` chars (default space; capped at 16 MiB). |
| `rpad(s, size[, pad])` | 2–3 | Right-pad `s` to `size` chars (default space; capped at 16 MiB). |
| `position(s, sub)` / `strpos(s, sub)` | 2 | 1-based character index of first occurrence of `sub` in `s` (`0` if absent). Both take `(haystack, needle)` argument order. |
| `starts_with(s, prefix)` | 2 | `true` if `s` starts with `prefix`. |
| `ends_with(s, suffix)` | 2 | `true` if `s` ends with `suffix`. |
| `split(s, delim)` | 2 | Split `s` on `delim` into an array of strings. |
| `split_part(s, delim, index)` | 3 | 1-based field after splitting `s` on `delim` (`""` if `index <= 0` or out of range). |
| `concat_ws(sep, s1, ...)` | 2+ | Join non-null string arguments with `sep`. |
| `chr(code)` | 1 | Unicode character for integer codepoint `code`. |
| `codepoint(s)` | 1 | Integer Unicode codepoint of a single-character string. |
| `levenshtein_distance(a, b)` | 2 | Character edit distance between `a` and `b`. |
| `hamming_distance(a, b)` | 2 | Character Hamming distance between equal-length strings `a` and `b`. |

## Regular Expressions

| Function | Arity | Description |
| --- | --- | --- |
| `regexp_like(s, pattern)` | 2 | `true` if `s` matches regex `pattern`. |
| `regexp_extract(s, pattern[, group])` | 2–3 | First match (or capture group `group`, default `0`), or `NULL`. |
| `regexp_extract_all(s, pattern)` | 2 | Array of all non-overlapping matches of `pattern` in `s`. |
| `regexp_replace(s, pattern, replacement)` | 3 | Replace all matches of `pattern` in `s` with `replacement` (supports Rust `regex` capture expansions `$0`, `$1`, `$name`, `${name}`; unknown names expand to `""`; write `$$` for a literal `$`). |
| `regexp_split(s, pattern)` | 2 | Split `s` by regex `pattern` into an array of strings. |
| `regexp_count(s, pattern)` | 2 | Count of non-overlapping matches of `pattern` in `s`. |

## Date & Time

All timestamp functions accept both native `DateTime` values (from ELB/ALB/S3/Squid logs or `CAST(... AS TIMESTAMP)`) and ISO 8601 / RFC 3339 strings. Unit arguments accept both singular and plural forms case-insensitively (`'day'` / `'days'`, `'hour'` / `'hours'`, etc.).

| Function | Arity | Description |
| --- | --- | --- |
| `date_part(unit, ts)` | 2 | Extract component as `Float64`: `millisecond` (`0..999`), `second`, `minute`, `hour`, `day`, `week` (ISO), `month`, `quarter`, `year`, `dow`/`dayofweek` (`0`=Sun..`6`=Sat), `isodow`/`day_of_week` (`1`=Mon..`7`=Sun), `doy`/`dayofyear`/`day_of_year` (`1..366`), `epoch`. |
| `date_trunc(unit, ts)` | 2 | Truncate `ts` to `second`, `minute`, `hour`, `day`, `week` (ISO Monday), `month`, `quarter`, or `year` in `ts`'s local offset. |
| `date_add(unit, amount, ts)` | 3 | Add signed integer `amount` of `second`, `minute`, `hour`, `day`, `week`, `month`, `quarter`, or `year` (with end-of-month clamping). |
| `date_diff(unit, start, end)` | 3 | Elapsed whole units (`second`, `minute`, `hour`, `day`, `week`) from `start` to `end`, truncated toward zero. |
| `time_bucket(interval, ts)` | 2 | Align `ts` to fixed bucket width (e.g. `'5m'`, `'15 seconds'`, `'1 hour'`, `'1d'`). |
| `year(ts)` | 1 | Year (`Int64`). |
| `month(ts)` | 1 | Month `1..12` (`Int64`). |
| `day(ts)` | 1 | Day of month `1..31` (`Int64`). |
| `hour(ts)` | 1 | Hour `0..23` (`Int64`). |
| `minute(ts)` | 1 | Minute `0..59` (`Int64`). |
| `second(ts)` | 1 | Second `0..59` (`Int64`). |
| `millisecond(ts)` | 1 | Sub-second milliseconds `0..999` (`Int64`). |
| `quarter(ts)` | 1 | Calendar quarter `1..4` (`Int64`). |
| `week(ts)` | 1 | ISO 8601 week number `1..53` (`Int64`). |
| `day_of_week(ts)` | 1 | ISO day of week `1`=Monday..`7`=Sunday (`Int64`). |
| `day_of_year(ts)` | 1 | Day of year `1..366` (`Int64`). |
| `from_unixtime(epoch)` | 1 | Convert Unix epoch seconds (`Int64` or `Float64`) to UTC `DateTime`. |
| `to_unixtime(ts)` | 1 | Convert `DateTime` / timestamp string to Unix epoch seconds (`Int64`). |
| `now()` | 0 | Current UTC `DateTime` (fixed at query execution start). |

## URL, Host & Network (Log Inspection)

URL functions accept `HttpRequest` values (the `request` column of ELB and ALB logs) or strings: a URL, a path-relative URL such as `'/api/v1/users?id=42'` (the `path` column of CLF and combined logs), or a request line such as `'GET /a?b=c HTTP/1.1'` (the `request_uri` column of S3 logs). Host and IP functions accept `Host` (`host:port`) values or strings, with or without a port.

What a client sends can be anything, so text that is no URL, host or address does not end the query: the function is `NULL` for that row, as in `is_private_ip('-')` or `url_host('not a url')`. A URL needs its scheme: `url_host('example.com/a')` is `NULL`. To find such rows, write `WHERE is_private_ip(ip) IS NULL AND ip IS NOT NULL`. A value of another type (`is_private_ip(7)`) and a malformed CIDR block (`cidr_match(ip, '10.0.0.0/33')`) are errors.

| Function | Arity | Description |
| --- | --- | --- |
| `url_host(url)` | 1 | Host component of a URL (`NULL` for path-relative URLs). |
| `url_port(url)` | 1 | Explicit port number (`Int64`, including explicit default ports like `:80`/`:443`) or `NULL`. |
| `url_path(url)` | 1 | Path component of a URL. |
| `url_query(url)` | 1 | Query string component of a URL. |
| `url_fragment(url)` | 1 | Fragment (`#...`) component of a URL. |
| `url_path_segments(url, idx)` | 2 | Segment at index `idx` of the URL path. |
| `url_path_bucket(url, idx, target)` | 3 | Normalize path segment at `idx` to `target` for grouping routes. |
| `url_extract_parameter(url, param)` | 2 | First percent-decoded value of query parameter `param`, or `NULL` if absent. |
| `host_name(host)` | 1 | Hostname / IP from a `Host` (`host:port`) or string (`host`, `host:port`, `[ipv6]:port`). |
| `host_port(host)` | 1 | Port (`Int64`) from a `Host` or string (`NULL` when no port is present). |
| `cidr_match(ip, cidr)` | 2 | `true` if IPv4/IPv6 address (or `Host` hostname) falls inside CIDR block (e.g., `'10.0.0.0/8'`, `'2001:db8::/32'`). |
| `is_private_ip(ip)` | 1 | `true` if IPv4/IPv6 address (or `Host` hostname) is private/loopback/link-local/CGNAT/ULA. |

## Array

| Function | Arity | Description |
| --- | --- | --- |
| `cardinality(arr)` | 1 | Number of elements in an array (or entries in an object). |
| `array_length(arr)` | 1 | Number of elements in an array (`Int64`). |
| `array_sort(arr)` | 1 | Sort array elements using logq's unified value order. |
| `array_distinct(arr)` | 1 | Deduplicate array elements preserving first occurrence. |
| `array_contains(arr, elem)` | 2 | `true` if `arr` contains `elem`. |
| `array_position(arr, elem)` | 2 | 1-based index of first occurrence of `elem` in `arr` (`0` if absent). |
| `array_min(arr)` | 1 | Minimum non-null element of `arr`. |
| `array_max(arr)` | 1 | Maximum non-null element of `arr`. |
| `array_join(arr, delim[, null_rep])` | 2–3 | Join array elements as strings with `delim` (skipping `NULL`s unless `null_rep` is given). |
| `flatten(arr)` | 1 | Flatten one level of nested arrays. |
| `array_intersect(a, b)` | 2 | Distinct elements present in both arrays. |
| `array_union(a, b)` | 2 | Distinct elements present in either array. |
| `array_except(a, b)` | 2 | Distinct elements in `a` not in `b`. |
| `array_remove(arr, elem)` | 2 | Remove all occurrences equal to `elem`. |
| `slice(arr, start, length)` | 3 | 1-based subarray slice (`[]` if `start < 1`, `start` is past the end, or `length <= 0`; negative `start` does not count from the end). |
| `shuffle(arr)` | 1 | Return a randomly shuffled copy of `arr`. |

## Map / Object

| Function | Arity | Description |
| --- | --- | --- |
| `map_keys(obj)` | 1 | Array of keys of an object/tuple. |
| `map_values(obj)` | 1 | Array of values of an object/tuple. |
| `map_entries(obj)` | 1 | Array of `[key, value]` two-element arrays. |
| `element_at(container, key)` | 2 | 1-based array lookup (`NULL` if index `<= 0` or out of range; negative indices do not count from the end) or object field lookup (`NULL` if absent). |
| `map_concat(a, b)` | 2 | Merge two objects (`b` overrides colliding keys from `a`). |
| `map_from_entries(arr)` | 1 | Build an object from an array of `[key, value]` two-element arrays (string keys; object entries are rejected). |

## JSON

| Function | Arity | Description |
| --- | --- | --- |
| `json_parse(s)` | 1 | Validate that `s` is valid JSON text and return `s` unchanged as a string (errors on invalid JSON). |
| `json_format(v)` | 1 | Serialize any `Value` to JSON text. |
| `json_extract(doc, path)` | 2 | Extract JSON value at JSONPath `path` (supports `$`, `$.key`, `$."a.b"`, `$.'a.b'`, `$["x-id"]`, `$['x-id']`, and `$[0]`; errors on invalid or unsupported syntax such as `$[*]`, `$[-1]`, or `$..a`). |
| `json_extract_scalar(doc, path)` | 2 | Extract scalar at JSONPath `path` as a string (non-scalars return `NULL`; same JSONPath subset as `json_extract`). |
| `json_array_length(doc)` | 1 | Length of a JSON array (`NULL` for non-arrays). |
| `json_array_contains(doc, val)` | 2 | `true` if JSON array `doc` contains `val` (integer tokens compare with exact precision against `Int` and `Float`; decimal/exponent tokens compare as `Float`). |
| `json_size(doc, path)` | 2 | Size of JSON array/object at `path` (`0` for scalars; same JSONPath subset as `json_extract`). |
| `is_json_scalar(doc)` | 1 | `true` if `doc` is a JSON scalar (not object or array). |

## Type Inspection & Formatting

| Function | Arity | Description |
| --- | --- | --- |
| `typeof(v)` | 1 | Type name string (`'integer'`, `'float'`, `'string'`, `'boolean'`, `'datetime'`, `'array'`, `'object'`, `'null'`, `'missing'`, `'host'`, `'http_request'`). |
| `try_cast(v, type_name)` | 2 | Cast `v` to `'int'`, `'float'`, `'varchar'`/`'string'`, `'boolean'`, or `'timestamp'`/`'datetime'`, returning `NULL` on failure instead of an error. |
| `to_base(n, radix)` | 2 | Format `Int64` `n` in base `radix` (`2..=36`). |
| `from_base(s, radix)` | 2 | Parse string `s` in base `radix` (`2..=36`) to `Int64`. |
| `format_number(n, decimals)` | 2 | Format numeric `n` with fixed decimal places. |

## Special SQL Expressions

- `CAST(expr AS type)` — targets `INT`/`INTEGER`, `FLOAT`, `VARCHAR`/`STRING`, `BOOLEAN`/`BOOL`, `TIMESTAMP`/`DATETIME`.
- `COALESCE(e1, e2, ...)` — returns first argument that is neither `NULL` nor `MISSING` (evaluated left to right, short-circuiting).
- `NULLIF(a, b)` — returns `NULL` when `a = b`, else `a` (evaluates `a` once).
- `CASE WHEN cond THEN val ... [ELSE val] END` and `CASE expr WHEN val THEN res ... [ELSE res] END`.
- `expr [NOT] BETWEEN lo AND hi`, `expr [NOT] IN (...)`, `expr [NOT] LIKE pat`, `expr [NOT] ILIKE pat`, `expr IS [NOT] NULL`, `expr IS [NOT] MISSING`.

## Aggregate Functions

All aggregate functions support LZ4-compressed external spilling under `--max-memory` (including single-group overflow for `COUNT`/`SUM`/`AVG(DISTINCT)` and `PERCENTILE_DISC`, HyperLogLog register spill for `APPROX_COUNT_DISTINCT`, and T-Digest centroid spill for `APPROX_PERCENTILE`).

| Aggregate | Description |
| --- | --- |
| `COUNT(*)` / `COUNT(expr)` | Count rows or non-null/non-missing values (`Int64`). |
| `COUNT(DISTINCT expr)` | Exact count of distinct non-null/non-missing values (`Int64`). |
| `SUM(expr)` / `SUM(DISTINCT expr)` | Exact `Int64` sum for integer-only inputs (checked `i128` accumulation), exact order-independent `Float64` sum (`ExactFloatSum`) when floats appear. |
| `AVG(expr)` / `AVG(DISTINCT expr)` | Exact order-independent arithmetic mean (`Float64`). |
| `MIN(expr)` / `MAX(expr)` | Minimum / maximum non-null value (also accepts `DISTINCT`). |
| `FIRST(expr)` / `LAST(expr)` | First / last non-missing value in input order (retains `NULL`). |
| `PERCENTILE_DISC(p) WITHIN GROUP (ORDER BY expr [ASC\|DESC])` | Exact discrete nearest-rank percentile (`p` in `[0.0, 1.0]`). |
| `APPROX_PERCENTILE(p) WITHIN GROUP (ORDER BY expr [ASC\|DESC])` | Approximate T-Digest percentile (`Float64`). |
| `APPROX_COUNT_DISTINCT(expr)` | Approximate distinct count via 256-register HyperLogLog (`Int64`). |
| `GROUP AS g` | Collects all group input tuples into an array bound to `g` (PartiQL §11). |
