#![no_main]

//! Differential fuzzing of `star_scan::canonical_json_bytes` against `RecordDecoder` +
//! `write_json_record`. Any accepted line must decode validly and serialize byte-for-byte
//! identically to the zero-DOM fast path.

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Err(divergence) = logq::bench_internals::canonical_json_differential(data) {
        panic!("{divergence}\ninput: {:?}", String::from_utf8_lossy(data));
    }
});
