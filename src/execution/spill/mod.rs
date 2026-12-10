//! Shared compressed temporary spill layer for external execution (`ORDER BY`, `GROUP BY`,
//! `DISTINCT`, `HashJoin`, and `INTERSECT`/`EXCEPT`).
//!
//! All spilled data is written in framed LZ4-compressed blocks into anonymous temporary files
//! (`tempfile::tempfile()`). Each pass or partition holds its own `Arc<File>` so dropping a
//! finished pass or consumed partition reclaims temporary disk space immediately.
//!
//! Block wire format (8-byte header followed by `stored_len` payload bytes):
//! - `raw_len: u32` (little-endian uncompressed byte length)
//! - `stored_word: u32` (bit 31 = `1` if LZ4-compressed, `0` if stored raw; bits 0..30 = payload length)

mod codec;
mod io;
mod partition;

pub(crate) use codec::{
    SpilledSchemaRowDrain, decode_batch, encode_batch_rows, encode_value, put_bytes, put_len, put_string,
};
pub(crate) use io::{PartitionedSpillWriter, SpillBlockReader, SpillBlockWriter, SpillFile, SpillSegment};
#[cfg(test)]
use io::{lz4_compress, lz4_decompress};
pub(crate) use partition::{partition_hash, repartition_paired_segments, repartition_single_segment};

use crate::execution::types::StreamError;
use std::io as std_io;

/// Flag set in bit 31 of `stored_word` when the payload is LZ4-compressed.
const FLAG_COMPRESSED: u32 = 1 << 31;
const STORED_LEN_MASK: u32 = !FLAG_COMPRESSED;
/// Hard ceiling on a single decompressed frame so a corrupt spill file cannot OOM.
const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
/// Minimum `--max-memory` budget required to activate external hash-partitioned spill
/// (`GROUP BY`, `DISTINCT`, `HashJoin`, `INTERSECT`/`EXCEPT`). Smaller budgets fail
/// cleanly with `MemoryBudgetExceeded` instead of thrashing tiny buffers.
pub(crate) const MIN_HASH_SPILL_BUDGET: usize = 128 * 1024;
/// Maximum recursive repartitioning depth for skewed hash-spill partitions.
pub(crate) const MAX_SPILL_RECURSION_DEPTH: usize = 4;

/// Choose `(num_partitions, flush_bytes_per_partition)` so total write-buffer memory across
/// all partition writers stays comfortably within a fraction of `budget`.
pub(crate) fn choose_hash_partitions(budget: Option<usize>) -> (usize, usize) {
    match budget {
        None => (8, 16 * 1024),
        Some(b) if b < 512 * 1024 => (4, 8 * 1024),
        Some(b) if b < 2 * 1024 * 1024 => (8, 16 * 1024),
        Some(b) if b < 16 * 1024 * 1024 => (16, 32 * 1024),
        Some(_) => (32, 64 * 1024),
    }
}

/// Target maximum estimated bytes for one spilled output batch so downstream operators
/// (like `BatchOrderByOperator::new_top_n`) that reserve each incoming batch stay comfortably
/// inside `--max-memory`.
pub(crate) fn spill_output_batch_bytes(budget: Option<usize>) -> usize {
    match budget {
        None => 2 * 1024 * 1024,
        Some(b) => (b / 8).clamp(8 * 1024, 2 * 1024 * 1024),
    }
}

/// Optional test hook (`LOGQ_SPILL_*_ROWS=n`) forcing hash-partitioned spill after `n` items
/// even without a tight `--max-memory` budget, so small tests and differential fuzzing
/// exercise the full spill + partition-merge + order-restoration pipeline.
pub(crate) fn spill_row_threshold(env_var: &str) -> Option<usize> {
    std::env::var(env_var)
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
}

// Lossless Value encoding tags (shared with sort_spill, groupby spill, join spill).
const TAG_MISSING: u8 = 0;
const TAG_NULL: u8 = 1;
const TAG_FALSE: u8 = 2;
const TAG_TRUE: u8 = 3;
const TAG_INT: u8 = 4;
const TAG_FLOAT: u8 = 5;
const TAG_STRING: u8 = 6;
const TAG_DATETIME: u8 = 7;
const TAG_HOST: u8 = 8;
const TAG_HTTP_REQUEST: u8 = 9;
const TAG_OBJECT: u8 = 10;
const TAG_ARRAY: u8 = 11;

// Columnar TypedColumn tags.
const COL_INT64: u8 = 0;
const COL_FLOAT64: u8 = 1;
const COL_BOOLEAN: u8 = 2;
const COL_UTF8: u8 = 3;
const COL_DICT_UTF8: u8 = 4;
const COL_DATETIME: u8 = 5;
const COL_MIXED: u8 = 6;

pub(crate) fn spill_io_error(error: std_io::Error) -> StreamError {
    StreamError::General(format!("temporary spill file: {error}"))
}

pub(crate) fn corrupt(what: &str) -> std_io::Error {
    std_io::Error::new(std_io::ErrorKind::InvalidData, format!("corrupt spill data ({what})"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::types::Value;
    use crate::execution::batch::BatchToRowAdapter;
    use crate::execution::batch::{ColumnBatch, TypedColumn};
    use crate::simd::bitmap::Bitmap;
    use crate::simd::padded_vec::PaddedVec;
    use crate::simd::selection::SelectionVector;
    use proptest::prelude::*;
    use std::io;
    use std::sync::Arc;

    #[test]
    fn lz4_round_trips_edge_cases_and_repetitive_logs() {
        let cases: Vec<Vec<u8>> = vec![
            vec![],
            vec![42],
            b"short".to_vec(),
            b"0123456789ab".to_vec(),
            vec![b'a'; 100_000],
            b"2026-12-05T12:00:00Z GET /api/v1/items/123 HTTP/1.1 200 OK\n".repeat(2000),
            (0..=255u8).cycle().take(70_000).collect(),
        ];
        let mut comp = Vec::new();
        let mut decomp = Vec::new();
        for case in cases {
            lz4_compress(&case, &mut comp);
            lz4_decompress(&comp, case.len(), &mut decomp).unwrap();
            assert_eq!(decomp, case);
        }

        // Verify strong compression on log-like text.
        let logs = b"{\"service\":\"auth\",\"status\":200,\"path\":\"/api/v1/login\"}\n".repeat(1000);
        lz4_compress(&logs, &mut comp);
        assert!(
            comp.len() * 10 < logs.len(),
            "expected >10x compression on repetitive logs, got {} vs {}",
            comp.len(),
            logs.len()
        );
    }

    #[test]
    fn lz4_rejects_corrupt_inputs() {
        let mut out = Vec::new();
        // Zero offset
        assert!(lz4_decompress(&[0x10, b'a', 0x00, 0x00], 5, &mut out).is_err());
        // Offset larger than output
        assert!(lz4_decompress(&[0x10, b'a', 0x05, 0x00], 5, &mut out).is_err());
        // Truncated literal
        assert!(lz4_decompress(&[0x50, b'a', b'b'], 5, &mut out).is_err());
        // Length mismatch
        assert!(lz4_decompress(&[0x20, b'a', b'b'], 3, &mut out).is_err());
    }

    proptest! {
        #[test]
        fn lz4_round_trips_arbitrary_bytes(data in prop::collection::vec(any::<u8>(), 0..8192)) {
            let mut comp = Vec::new();
            let mut decomp = Vec::new();
            lz4_compress(&data, &mut comp);
            lz4_decompress(&comp, data.len(), &mut decomp).unwrap();
            prop_assert_eq!(decomp, data);
        }
    }

    #[test]
    fn columnar_batch_spill_round_trips_all_column_types_and_selection() {
        let mut bm_null = Bitmap::all_set(4);
        bm_null.unset(1);
        let mut bm_missing = Bitmap::all_set(4);
        bm_missing.unset(2);
        let mut bool_data = Bitmap::all_unset(4);
        bool_data.set(0);
        bool_data.set(3);

        let batch = ColumnBatch {
            names: vec![
                "i".into(),
                "f".into(),
                "b".into(),
                "s".into(),
                "d".into(),
                "dt".into(),
                "m".into(),
            ],
            columns: vec![
                TypedColumn::Int64 {
                    data: PaddedVec::from_vec(vec![10, 0, 0, -42]),
                    null: bm_null.clone(),
                    missing: bm_missing.clone(),
                },
                TypedColumn::Float64 {
                    data: PaddedVec::from_vec(vec![1.5, 0.0, 0.0, -0.0]),
                    null: bm_null.clone(),
                    missing: bm_missing.clone(),
                },
                TypedColumn::Boolean {
                    data: bool_data,
                    null: bm_null.clone(),
                    missing: bm_missing.clone(),
                },
                TypedColumn::Utf8 {
                    data: PaddedVec::from_vec(b"hello!world".to_vec()),
                    offsets: PaddedVec::from_vec(vec![0, 5, 5, 5, 11]),
                    null: bm_null.clone(),
                    missing: bm_missing.clone(),
                },
                TypedColumn::DictUtf8 {
                    dict_data: PaddedVec::from_vec(b"redblue".to_vec()),
                    dict_offsets: PaddedVec::from_vec(vec![0, 3, 7]),
                    codes: PaddedVec::from_vec(vec![0, 0, 0, 1]),
                    null: bm_null.clone(),
                    missing: bm_missing.clone(),
                },
                TypedColumn::DateTime {
                    data: PaddedVec::from_vec(vec![1_700_000_000_000_000_000, 0, 0, 1_700_000_001_000_000_000]),
                    null: bm_null.clone(),
                    missing: bm_missing.clone(),
                },
                TypedColumn::Mixed {
                    data: vec![
                        Value::Int(7),
                        Value::Null,
                        Value::Missing,
                        Value::Array(vec![Value::String("x".into()), Value::Boolean(false)]),
                    ],
                    null: bm_null,
                    missing: bm_missing,
                },
            ],
            selection: SelectionVector::Bitmap({
                let mut sel = Bitmap::all_unset(4);
                sel.set(0);
                sel.set(1);
                sel.set(2);
                sel.set(3);
                sel
            }),
            len: 4,
        };

        let mut writer = SpillBlockWriter::create(4096).unwrap();
        encode_batch_rows(&batch, Some(&[0, 1, 2, 3]), writer.buf());
        encode_batch_rows(&batch, Some(&[0, 3]), writer.buf());
        let seg = writer.finish().unwrap().unwrap();

        let mut reader = SpillBlockReader::open(seg);
        let b1 = decode_batch(&mut reader, batch.names.clone()).unwrap();
        let b2 = decode_batch(&mut reader, batch.names.clone()).unwrap();
        assert!(reader.is_exhausted());

        assert_eq!(b1.len, 4);
        for c in 0..batch.columns.len() {
            for r in 0..4 {
                assert_eq!(
                    BatchToRowAdapter::extract_value(&b1.columns[c], r),
                    BatchToRowAdapter::extract_value(&batch.columns[c], r),
                    "col {c} row {r}"
                );
            }
        }
        assert_eq!(b2.len, 2);
        for c in 0..batch.columns.len() {
            assert_eq!(
                BatchToRowAdapter::extract_value(&b2.columns[c], 0),
                BatchToRowAdapter::extract_value(&batch.columns[c], 0)
            );
            assert_eq!(
                BatchToRowAdapter::extract_value(&b2.columns[c], 1),
                BatchToRowAdapter::extract_value(&batch.columns[c], 3)
            );
        }
    }

    #[test]
    fn lz4_match_extension_mismatch_near_match_limit_round_trips() {
        // Regression test: an 8-byte comparison finding a mismatch within 8 bytes of
        // match_limit must not re-enter the byte-tail loop with an unadvanced candidate cursor.
        let mut comp = Vec::new();
        let mut decomp = Vec::new();
        for tail_len in 0..=16 {
            for mismatch_at in 4..12 {
                let mut data = Vec::new();
                data.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]);
                data.extend_from_slice(&[b'x'; 20]);
                let start = data.len();
                data.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]);
                data[start + mismatch_at] ^= 0xff;
                data.extend(std::iter::repeat_n(b'z', tail_len));
                lz4_compress(&data, &mut comp);
                lz4_decompress(&comp, data.len(), &mut decomp).unwrap();
                assert_eq!(decomp, data, "tail_len={tail_len}, mismatch_at={mismatch_at}");
            }
        }
    }

    #[test]
    fn spill_block_writer_compresses_repetitive_frames_on_disk() {
        let mut writer = SpillBlockWriter::create(64 * 1024).unwrap();
        let line = b"{\"host\":\"web-01\",\"status\":200,\"path\":\"/api/v1/health\"}\n";
        let raw_total = line.len() * 2000;
        for _ in 0..2000 {
            writer.buf().extend_from_slice(line);
            writer.maybe_flush().unwrap();
        }
        let seg = writer.finish().unwrap().unwrap();
        let seg_bytes = seg.total_bytes();
        assert!(
            (seg_bytes as usize) * 5 < raw_total,
            "expected >5x on-disk compression, got {} bytes for {} raw bytes",
            seg_bytes,
            raw_total
        );
        let mut reader = SpillBlockReader::open(seg);
        let mut decoded = Vec::with_capacity(raw_total);
        while !reader.is_exhausted() {
            decoded.push(reader.byte().unwrap());
        }
        assert_eq!(decoded.len(), raw_total);
        assert!(decoded.starts_with(line));
    }

    #[test]
    fn partitioned_spill_writer_multiplexes_extents_and_supports_parallel_reads() {
        let num_parts = 16;
        let mut writer = PartitionedSpillWriter::create(num_parts, 4096).unwrap();
        let mut expected: Vec<Vec<u8>> = vec![Vec::new(); num_parts];
        // Interleave writes across partitions so each partition spans multiple non-contiguous extents.
        for round in 0..80u32 {
            for (p, exp) in expected.iter_mut().enumerate() {
                let payload = format!("part={p:02},round={round:04},pad=0123456789abcdef0123456789abcdef\n");
                writer.buf(p).extend_from_slice(payload.as_bytes());
                exp.extend_from_slice(payload.as_bytes());
                writer.maybe_flush(p).unwrap();
            }
        }
        let segments = writer.finish().unwrap();
        assert_eq!(segments.len(), num_parts);
        // Every non-empty partition shares the single underlying Arc<File> and has >1 extent.
        let first_file = Arc::as_ptr(&segments[0].as_ref().unwrap().file);
        for seg in segments.iter().flatten() {
            assert_eq!(Arc::as_ptr(&seg.file), first_file);
            assert!(seg.extents.len() >= 2, "expected multiple interleaved extents");
        }
        // Read all partitions concurrently from the shared Arc<File> via std::thread::scope.
        std::thread::scope(|scope| {
            let handles: Vec<_> = segments
                .into_iter()
                .enumerate()
                .map(|(p, seg)| {
                    let exp = &expected[p];
                    scope.spawn(move || {
                        let mut reader = SpillBlockReader::open(seg.unwrap());
                        let mut got = Vec::with_capacity(exp.len());
                        while !reader.is_exhausted() {
                            got.push(reader.byte().unwrap());
                        }
                        assert_eq!(&got, exp, "partition {p} mismatch");
                    })
                })
                .collect();
            for h in handles {
                h.join().unwrap();
            }
        });
    }

    #[test]
    fn decode_batch_accepts_sub_byte_per_row_batches_and_rejects_corrupt_len() {
        // 1-column Boolean batch (< 1 byte/row uncompressed) fitting in a single frame.
        for n in [100usize, 4096] {
            let mut data = Bitmap::all_unset(n);
            for r in (0..n).step_by(2) {
                data.set(r);
            }
            let batch = ColumnBatch {
                columns: vec![TypedColumn::Boolean {
                    data,
                    null: Bitmap::all_set(n),
                    missing: Bitmap::all_set(n),
                }],
                names: vec!["b".to_string()],
                selection: SelectionVector::All,
                len: n,
            };
            let mut writer = SpillBlockWriter::create(64 * 1024).unwrap();
            encode_batch_rows(&batch, None, writer.buf());
            let seg = writer.finish().unwrap().unwrap();
            let mut reader = SpillBlockReader::open(seg);
            let decoded = decode_batch(&mut reader, vec!["b".to_string()]).unwrap();
            assert_eq!(decoded.len, n);
            let TypedColumn::Boolean { data, .. } = &decoded.columns[0] else {
                panic!("expected Boolean column");
            };
            for r in 0..n {
                assert_eq!(data.is_set(r), r % 2 == 0);
            }
            assert!(reader.is_exhausted());
        }

        // 1-column all-NULL Mixed batch (0.25 bytes/row uncompressed).
        let n = 256;
        let mixed_batch = ColumnBatch {
            columns: vec![TypedColumn::Mixed {
                data: vec![Value::Null; n],
                null: Bitmap::all_unset(n),
                missing: Bitmap::all_set(n),
            }],
            names: vec!["m".to_string()],
            selection: SelectionVector::All,
            len: n,
        };
        let mut writer = SpillBlockWriter::create(64 * 1024).unwrap();
        encode_batch_rows(&mixed_batch, None, writer.buf());
        let seg = writer.finish().unwrap().unwrap();
        let mut reader = SpillBlockReader::open(seg);
        let decoded = decode_batch(&mut reader, vec!["m".to_string()]).unwrap();
        assert_eq!(decoded.len, n);
        assert!(reader.is_exhausted());

        // 0-column batch (0 bytes/row).
        let zero_col = ColumnBatch {
            columns: Vec::new(),
            names: Vec::new(),
            selection: SelectionVector::All,
            len: 1000,
        };
        let mut writer = SpillBlockWriter::create(64 * 1024).unwrap();
        encode_batch_rows(&zero_col, None, writer.buf());
        let seg = writer.finish().unwrap().unwrap();
        let mut reader = SpillBlockReader::open(seg);
        let decoded = decode_batch(&mut reader, Vec::new()).unwrap();
        assert_eq!(decoded.len, 1000);
        assert!(decoded.columns.is_empty());

        // Corrupt inflated row count with 1 column is still rejected immediately before allocation.
        let mut writer = SpillBlockWriter::create(64 * 1024).unwrap();
        put_len(writer.buf(), 1_000_000_000);
        put_len(writer.buf(), 1);
        let seg = writer.finish().unwrap().unwrap();
        let mut reader = SpillBlockReader::open(seg);
        let Err(err) = decode_batch(&mut reader, vec!["x".to_string()]) else {
            panic!("expected corrupt length error");
        };
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    #[kani::unwind(35)]
    fn verify_lz4_roundtrip_bounded() {
        let len: usize = kani::any();
        kani::assume(len <= 32);
        let raw: [u8; 32] = kani::any();
        let src = &raw[..len];
        let mut comp = Vec::new();
        let mut decomp = Vec::new();
        lz4_compress(src, &mut comp);
        let res = lz4_decompress(&comp, len, &mut decomp);
        assert!(res.is_ok());
        assert_eq!(decomp.as_slice(), src);
    }

    #[kani::proof]
    #[kani::unwind(20)]
    fn verify_lz4_decompress_no_panic_on_corrupt() {
        let src_len: usize = kani::any();
        let expected_len: usize = kani::any();
        kani::assume(src_len <= 16);
        kani::assume(expected_len <= 32);
        let raw: [u8; 16] = kani::any();
        let mut out = Vec::new();
        if lz4_decompress(&raw[..src_len], expected_len, &mut out).is_ok() {
            assert_eq!(out.len(), expected_len);
        }
    }
}
