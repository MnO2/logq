# Fuzzing

## Parser

The `parse_query` target feeds arbitrary UTF-8 to the production nom parser and
allows normal parse failures. Its only assertion is that parsing never panics or
hits a sanitizer error.

Refresh the checked-in seed corpus after adding parser tests:

```sh
python3 scripts/extract_sql_corpus.py
```

Run the target with nightly Rust. A one-hour local soak is:

```sh
cargo +nightly fuzz run parse_query -- -max_len=512 -max_total_time=3600 \
  -dict=fuzz/parse_query.dict
```

`parse_query.dict` mirrors the keyword table and operator tokens in
`src/syntax/parser.rs` so mutations reach keyword-boundary and precedence
code without rediscovering the vocabulary; extend it when the grammar gains
keywords.

CI runs a non-blocking one-minute smoke test. Long fuzz runs remain a local or
scheduled maintenance task so a transient infrastructure failure cannot block a
pull request.

The 512-byte ceiling accommodates the checked-in seed queries during quick fuzz runs.
Recursive expression, subquery, and chain nesting are guarded by `MAX_PARSE_DEPTH` (96)
and `ChainGuard` (`MAX_CHAIN_LENGTH` / `MAX_LOGICAL_CHAIN_LENGTH`), so multi-kilobyte
parenthesis-only or deeply nested adversarial inputs fail cleanly with a structured error
rather than overflowing the stack. An earlier unbounded soak also found and fixed integer
and `LIMIT` overflow panics.

## JSONL scan

The `json_scan` target is differential: it runs the JSONL batch scan — the SIMD window
fast path, its bail to the framed path, and serde_json — and the row reader's full decode
over the same bytes (`bench_internals::json_scan_differential`). The first input byte
picks which fields the scan projects and whether it dictionary-encodes strings; the rest
is the JSONL input. Both must return the same rows with the same values (type and bits:
`Int64` against `Float64`, `-0`, NULL against MISSING), and the batch scan must fail
exactly when the row reader fails, never returning a row the row reader does not.

```sh
cargo +nightly fuzz run json_scan fuzz/corpus/json_scan -- -dict=fuzz/json_scan.dict \
  -max_len=4096 -max_total_time=3600 -jobs=4 -workers=4
```

`json_scan.dict` holds JSON structure, escapes, surrogates, and the numbers at the edges
of the `Int64` and finite `Float64` ranges.

## Canonical JSON zero-DOM pass-through

The `canonical_json` target is differential: it feeds arbitrary UTF-8 lines to
`star_scan::canonical_json_bytes` (`bench_internals::canonical_json_differential`) and
asserts that every accepted line decodes cleanly through `RecordDecoder` and re-serializes
through `write_json_record` to the exact same bytes (including float formatting, string
escapes, integer range edges, `-0` vs `-0.0`, and duplicate-key rejection).

```sh
cargo +nightly fuzz run canonical_json -- -dict=fuzz/json_scan.dict \
  -max_len=2048 -max_total_time=3600 -jobs=4 -workers=4
```
