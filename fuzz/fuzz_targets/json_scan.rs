#![no_main]

//! Differential fuzzing of the JSONL batch scan (SIMD window fast path, bail to the framed
//! path, serde_json) against the row reader's full decode. The first byte picks which fields
//! the scan projects and whether it dictionary-encodes strings; the rest is the JSONL input.

use libfuzzer_sys::fuzz_target;

const FIELDS: [&str; 7] = ["a", "b", "s", "n", "", "é", "x"];

fuzz_target!(|data: &[u8]| {
    let Some((&selector, input)) = data.split_first() else {
        return;
    };
    let fields: Vec<&str> = FIELDS
        .iter()
        .enumerate()
        .filter(|(bit, _)| selector & (1 << bit) != 0)
        .map(|(_, field)| *field)
        .collect();
    let dictionary = selector & 0x80 != 0;
    if let Err(divergence) = logq::bench_internals::json_scan_differential(input, &fields, dictionary) {
        panic!("{divergence}\ninput: {:?}", String::from_utf8_lossy(input));
    }
});
