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

use crate::common::types::{Host, HttpRequest, Value, parse_http_method, parse_http_version};
use crate::execution::batch::{ColumnBatch, TypedColumn};
use crate::execution::types::{StreamError, StreamResult};
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVec;
use crate::simd::selection::SelectionVector;
use linked_hash_map::LinkedHashMap;
use ordered_float::OrderedFloat;
use std::fs::File;
use std::io;
#[cfg(not(unix))]
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;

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

pub(crate) fn spill_io_error(error: io::Error) -> StreamError {
    StreamError::General(format!("temporary spill file: {error}"))
}

pub(crate) fn corrupt(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("corrupt spill data ({what})"))
}

// ---------------------------------------------------------------------------
// Zero-dependency safe LZ4 block codec (standard LZ4 block format)
// ---------------------------------------------------------------------------

const LZ4_HASH_LOG: usize = 12;
const LZ4_HASH_SIZE: usize = 1 << LZ4_HASH_LOG;
const LZ4_MIN_MATCH: usize = 4;
const LZ4_MAX_DISTANCE: usize = 65_535;
const LZ4_MFLIMIT: usize = 12;
const LZ4_LAST_LITERALS: usize = 5;

#[inline]
fn lz4_hash4(src: &[u8], pos: usize) -> usize {
    let v = u32::from_le_bytes([src[pos], src[pos + 1], src[pos + 2], src[pos + 3]]);
    (v.wrapping_mul(2_654_435_761_u32) >> (32 - LZ4_HASH_LOG)) as usize
}

#[inline]
fn read_u32_le(src: &[u8], pos: usize) -> u32 {
    u32::from_le_bytes([src[pos], src[pos + 1], src[pos + 2], src[pos + 3]])
}

#[inline]
fn push_ext_len(out: &mut Vec<u8>, mut len: usize) {
    while len >= 255 {
        out.push(255);
        len -= 255;
    }
    out.push(len as u8);
}

/// Compress `src` into `out` (cleared first) using the standard LZ4 block format.
pub(crate) fn lz4_compress(src: &[u8], out: &mut Vec<u8>) {
    out.clear();
    let len = src.len();
    if len == 0 {
        return;
    }
    if len < LZ4_MFLIMIT {
        let token = (len.min(15) as u8) << 4;
        out.push(token);
        if len >= 15 {
            push_ext_len(out, len - 15);
        }
        out.extend_from_slice(src);
        return;
    }

    let mut table = [u32::MAX; LZ4_HASH_SIZE];
    let match_limit = len - LZ4_LAST_LITERALS;
    let mf_limit = len - LZ4_MFLIMIT;

    let mut ip: usize = 0;
    let mut anchor: usize = 0;

    table[lz4_hash4(src, 0)] = 0;
    ip += 1;

    while ip <= mf_limit {
        let mut step: usize = 1;
        let mut search_match_nb: usize = 1 << 6;
        let mut cand_pos: usize;

        loop {
            let h = lz4_hash4(src, ip);
            let prev = table[h];
            table[h] = ip as u32;

            if prev != u32::MAX {
                let cand = prev as usize;
                let dist = ip - cand;
                if dist > 0 && dist <= LZ4_MAX_DISTANCE && read_u32_le(src, cand) == read_u32_le(src, ip) {
                    cand_pos = cand;
                    break;
                }
            }

            ip += step;
            search_match_nb += 1;
            step = search_match_nb >> 6;
            if ip > mf_limit {
                // Emit trailing literals and finish.
                let lit_len = len - anchor;
                let token = (lit_len.min(15) as u8) << 4;
                out.push(token);
                if lit_len >= 15 {
                    push_ext_len(out, lit_len - 15);
                }
                out.extend_from_slice(&src[anchor..len]);
                return;
            }
        }

        // Extend match backwards while anchor < ip and cand_pos > 0.
        while ip > anchor && cand_pos > 0 && src[ip - 1] == src[cand_pos - 1] {
            ip -= 1;
            cand_pos -= 1;
        }

        // Emit literals `[anchor..ip]`.
        let lit_len = ip - anchor;
        let offset = (ip - cand_pos) as u16;

        // Extend match forwards up to `match_limit`.
        let mut m_ip = ip + LZ4_MIN_MATCH;
        let mut m_cand = cand_pos + LZ4_MIN_MATCH;
        let mut found_mismatch = false;
        while m_ip + 8 <= match_limit {
            let a = u64::from_le_bytes(src[m_ip..m_ip + 8].try_into().unwrap());
            let b = u64::from_le_bytes(src[m_cand..m_cand + 8].try_into().unwrap());
            let diff = a ^ b;
            if diff != 0 {
                m_ip += (diff.trailing_zeros() / 8) as usize;
                found_mismatch = true;
                break;
            }
            m_ip += 8;
            m_cand += 8;
        }
        if !found_mismatch {
            while m_ip < match_limit && src[m_ip] == src[m_cand] {
                m_ip += 1;
                m_cand += 1;
            }
        }
        let match_len = m_ip - ip - LZ4_MIN_MATCH;

        let token = ((lit_len.min(15) as u8) << 4) | (match_len.min(15) as u8);
        out.push(token);
        if lit_len >= 15 {
            push_ext_len(out, lit_len - 15);
        }
        out.extend_from_slice(&src[anchor..ip]);
        out.extend_from_slice(&offset.to_le_bytes());
        if match_len >= 15 {
            push_ext_len(out, match_len - 15);
        }

        ip = m_ip;
        anchor = ip;
        if ip <= mf_limit {
            table[lz4_hash4(src, ip - 2)] = (ip - 2) as u32;
        }
    }

    // Final literals.
    let lit_len = len - anchor;
    let token = (lit_len.min(15) as u8) << 4;
    out.push(token);
    if lit_len >= 15 {
        push_ext_len(out, lit_len - 15);
    }
    out.extend_from_slice(&src[anchor..len]);
}

/// Decompress an LZ4 block of known uncompressed size `expected_len` into `out` (cleared first).
pub(crate) fn lz4_decompress(src: &[u8], expected_len: usize, out: &mut Vec<u8>) -> io::Result<()> {
    out.clear();
    if expected_len == 0 {
        return if src.is_empty() {
            Ok(())
        } else {
            Err(corrupt("lz4 non-empty zero frame"))
        };
    }
    out.reserve(expected_len);

    let mut ip: usize = 0;
    while ip < src.len() {
        let token = src[ip];
        ip += 1;

        // Literal length.
        let mut lit_len = (token >> 4) as usize;
        if lit_len == 15 {
            loop {
                if ip >= src.len() {
                    return Err(corrupt("lz4 truncated literal length"));
                }
                let b = src[ip] as usize;
                ip += 1;
                lit_len = lit_len.checked_add(b).ok_or_else(|| corrupt("lz4 lit overflow"))?;
                if b != 255 {
                    break;
                }
            }
        }
        if ip.checked_add(lit_len).is_none_or(|end| end > src.len()) {
            return Err(corrupt("lz4 literal out of bounds"));
        }
        if out.len().checked_add(lit_len).is_none_or(|end| end > expected_len) {
            return Err(corrupt("lz4 literal exceeds frame"));
        }
        out.extend_from_slice(&src[ip..ip + lit_len]);
        ip += lit_len;

        if ip == src.len() {
            break;
        }

        // Match offset (2-byte LE).
        if ip + 2 > src.len() {
            return Err(corrupt("lz4 truncated offset"));
        }
        let offset = u16::from_le_bytes([src[ip], src[ip + 1]]) as usize;
        ip += 2;
        if offset == 0 || offset > out.len() {
            return Err(corrupt("lz4 invalid offset"));
        }

        // Match length.
        let mut match_len = ((token & 0x0F) as usize) + LZ4_MIN_MATCH;
        if (token & 0x0F) == 15 {
            loop {
                if ip >= src.len() {
                    return Err(corrupt("lz4 truncated match length"));
                }
                let b = src[ip] as usize;
                ip += 1;
                match_len = match_len.checked_add(b).ok_or_else(|| corrupt("lz4 match overflow"))?;
                if b != 255 {
                    break;
                }
            }
        }
        if out.len().checked_add(match_len).is_none_or(|end| end > expected_len) {
            return Err(corrupt("lz4 match exceeds frame"));
        }

        let match_start = out.len() - offset;
        if offset >= match_len {
            let old_len = out.len();
            out.resize(old_len + match_len, 0);
            out.copy_within(match_start..match_start + match_len, old_len);
        } else {
            // Overlapping match (e.g., run-length repetition).
            for i in 0..match_len {
                let b = out[match_start + i];
                out.push(b);
            }
        }
    }

    if out.len() != expected_len {
        return Err(corrupt("lz4 length mismatch"));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Framed compressed spill segments (each pass/worker shares one Arc<File>)
// ---------------------------------------------------------------------------

#[cfg(unix)]
#[inline]
fn read_exact_at_offset(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(windows)]
fn read_exact_at_offset(file: &File, mut offset: u64, mut buf: &mut [u8]) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match file.seek_read(buf, offset) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "failed to fill whole buffer",
                ));
            }
            Ok(n) => {
                offset += n as u64;
                buf = &mut buf[n..];
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
static FALLBACK_IO_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(not(any(unix, windows)))]
fn read_exact_at_offset(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    let _guard = FALLBACK_IO_LOCK.lock().unwrap();
    let mut f = file;
    f.seek(SeekFrom::Start(offset))?;
    f.read_exact(buf)
}

#[cfg(unix)]
#[inline]
fn write_all_at_offset(file: &File, offset: u64, buf: &[u8]) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(buf, offset)
}

#[cfg(windows)]
fn write_all_at_offset(file: &File, mut offset: u64, mut buf: &[u8]) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match file.seek_write(buf, offset) {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::WriteZero, "failed to write whole buffer")),
            Ok(n) => {
                offset += n as u64;
                buf = &buf[n..];
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn write_all_at_offset(file: &File, offset: u64, buf: &[u8]) -> io::Result<()> {
    let _guard = FALLBACK_IO_LOCK.lock().unwrap();
    let mut f = file;
    f.seek(SeekFrom::Start(offset))?;
    f.write_all(buf)
}

/// One contiguous byte range `(offset, bytes)` of compressed frames inside a shared spill file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SpillExtent {
    pub(crate) offset: u64,
    pub(crate) bytes: u64,
}

/// One or more compressed frame extents belonging to one run or hash partition inside an
/// anonymous spill file.
///
/// Single-run spills hold one inline extent; multiplexed hash-partition spills
/// ([`PartitionedSpillWriter`]) share a single `Arc<File>` across all partitions and record each
/// flushed block's `(offset, bytes)` as an extent. Positional reads (`read_exact_at` on Unix)
/// let multiple threads read disjoint partitions from the same `Arc<File>` concurrently.
#[derive(Clone, Debug)]
pub(crate) struct SpillSegment {
    pub(crate) file: Arc<File>,
    pub(crate) extents: smallvec::SmallVec<[SpillExtent; 2]>,
}

impl SpillSegment {
    pub(crate) fn single(file: Arc<File>, offset: u64, bytes: u64) -> Self {
        let mut extents = smallvec::SmallVec::new();
        if bytes > 0 {
            extents.push(SpillExtent { offset, bytes });
        }
        Self { file, extents }
    }

    pub(crate) fn from_extents(file: Arc<File>, extents: smallvec::SmallVec<[SpillExtent; 2]>) -> Option<Self> {
        if extents.is_empty() {
            None
        } else {
            Some(Self { file, extents })
        }
    }

    pub(crate) fn total_bytes(&self) -> u64 {
        self.extents.iter().map(|e| e.bytes).sum()
    }
}

/// Append-only anonymous spill file producing [`SpillSegment`]s.
pub(crate) struct SpillFile {
    file: Arc<File>,
    len: u64,
}

impl SpillFile {
    pub(crate) fn create() -> StreamResult<Self> {
        Ok(Self {
            file: Arc::new(tempfile::tempfile().map_err(spill_io_error)?),
            len: 0,
        })
    }

    pub(crate) fn len(&self) -> u64 {
        self.len
    }

    /// Reclaim trailing bytes written by an aborted run segment.
    pub(crate) fn truncate(&mut self, len: u64) {
        if len < self.len {
            let _ = self.file.set_len(len);
            self.len = len;
        }
    }

    #[cfg(test)]
    pub(crate) fn file(&self) -> Arc<File> {
        Arc::clone(&self.file)
    }

    pub(crate) fn append_frame(&mut self, raw: &[u8], scratch: &mut Vec<u8>) -> io::Result<SpillExtent> {
        let start = self.len;
        for chunk in raw.chunks(MAX_FRAME_BYTES) {
            let raw_len = chunk.len() as u32;
            lz4_compress(chunk, scratch);
            let use_compressed = scratch.len() < chunk.len().saturating_sub(chunk.len() / 8);
            let (stored_word, payload): (u32, &[u8]) = if use_compressed {
                let comp_len = u32::try_from(scratch.len()).map_err(|_| corrupt("compressed frame too large"))?;
                (comp_len | FLAG_COMPRESSED, scratch.as_slice())
            } else {
                (raw_len, chunk)
            };
            let mut header = [0u8; 8];
            header[..4].copy_from_slice(&raw_len.to_le_bytes());
            header[4..8].copy_from_slice(&stored_word.to_le_bytes());

            write_all_at_offset(&self.file, self.len, &header)?;
            write_all_at_offset(&self.file, self.len + 8, payload)?;
            self.len += 8 + payload.len() as u64;
        }
        Ok(SpillExtent {
            offset: start,
            bytes: self.len - start,
        })
    }

    /// Copy an existing compressed segment verbatim into this file (no decompression),
    /// allowing an odd trailing run in a multi-pass merge to release the previous pass's
    /// entire temporary file immediately.
    pub(crate) fn copy_segment(&mut self, seg: &SpillSegment) -> io::Result<SpillSegment> {
        let start = self.len;
        let mut buf = [0u8; 16 * 1024];
        for ext in &seg.extents {
            let mut src_pos = ext.offset;
            let mut remaining = ext.bytes;
            while remaining > 0 {
                let want = remaining.min(buf.len() as u64) as usize;
                read_exact_at_offset(&seg.file, src_pos, &mut buf[..want])?;
                write_all_at_offset(&self.file, self.len, &buf[..want])?;
                src_pos += want as u64;
                self.len += want as u64;
                remaining -= want as u64;
            }
        }
        Ok(SpillSegment::single(Arc::clone(&self.file), start, self.len - start))
    }

    /// Snapshot the bytes written since `start` as a standalone [`SpillSegment`].
    pub(crate) fn finish_segment(&self, start: u64) -> Option<SpillSegment> {
        let bytes = self.len.saturating_sub(start);
        if bytes == 0 {
            None
        } else {
            Some(SpillSegment::single(Arc::clone(&self.file), start, bytes))
        }
    }
}

/// Buffered writer that compresses accumulated raw bytes into LZ4 frames inside a [`SpillFile`].
pub(crate) struct SpillBlockWriter {
    file: SpillFile,
    raw_buf: Vec<u8>,
    comp_buf: Vec<u8>,
    flush_bytes: usize,
}

impl SpillBlockWriter {
    pub(crate) fn create(flush_bytes: usize) -> StreamResult<Self> {
        Ok(Self {
            file: SpillFile::create()?,
            raw_buf: Vec::new(),
            comp_buf: Vec::new(),
            flush_bytes: flush_bytes.max(4096),
        })
    }

    #[inline]
    pub(crate) fn buf(&mut self) -> &mut Vec<u8> {
        &mut self.raw_buf
    }

    #[inline]
    pub(crate) fn maybe_flush(&mut self) -> StreamResult<()> {
        if self.raw_buf.len() >= self.flush_bytes {
            self.flush()?;
        }
        Ok(())
    }

    pub(crate) fn flush(&mut self) -> StreamResult<()> {
        if !self.raw_buf.is_empty() {
            self.file
                .append_frame(&self.raw_buf, &mut self.comp_buf)
                .map_err(spill_io_error)?;
            self.raw_buf.clear();
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> StreamResult<Option<SpillSegment>> {
        self.flush()?;
        Ok(self.file.finish_segment(0))
    }
}

/// Hash-partitioned buffered writer multiplexing all `num_parts` partitions into ONE shared
/// anonymous [`SpillFile`], avoiding opening `num_parts` separate temporary files per worker.
pub(crate) struct PartitionedSpillWriter {
    file: SpillFile,
    bufs: Vec<Vec<u8>>,
    extents: Vec<smallvec::SmallVec<[SpillExtent; 2]>>,
    comp_buf: Vec<u8>,
    flush_bytes: usize,
}

impl PartitionedSpillWriter {
    pub(crate) fn create(num_parts: usize, flush_bytes: usize) -> StreamResult<Self> {
        Ok(Self {
            file: SpillFile::create()?,
            bufs: (0..num_parts).map(|_| Vec::new()).collect(),
            extents: (0..num_parts).map(|_| smallvec::SmallVec::new()).collect(),
            comp_buf: Vec::new(),
            flush_bytes: flush_bytes.max(4096),
        })
    }

    #[inline]
    pub(crate) fn num_parts(&self) -> usize {
        self.bufs.len()
    }

    #[inline]
    pub(crate) fn buf(&mut self, part: usize) -> &mut Vec<u8> {
        &mut self.bufs[part]
    }

    #[inline]
    pub(crate) fn maybe_flush(&mut self, part: usize) -> StreamResult<()> {
        if self.bufs[part].len() >= self.flush_bytes {
            self.flush_part(part)?;
        }
        Ok(())
    }

    pub(crate) fn flush_part(&mut self, part: usize) -> StreamResult<()> {
        if !self.bufs[part].is_empty() {
            let ext = self
                .file
                .append_frame(&self.bufs[part], &mut self.comp_buf)
                .map_err(spill_io_error)?;
            if ext.bytes > 0 {
                // Merge contiguous extents when two consecutive flushes belong to the same partition.
                if let Some(last) = self.extents[part].last_mut() {
                    if last.offset + last.bytes == ext.offset {
                        last.bytes += ext.bytes;
                    } else {
                        self.extents[part].push(ext);
                    }
                } else {
                    self.extents[part].push(ext);
                }
            }
            self.bufs[part].clear();
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> StreamResult<Vec<Option<SpillSegment>>> {
        for p in 0..self.bufs.len() {
            self.flush_part(p)?;
        }
        let file = self.file.file;
        Ok(self
            .extents
            .into_iter()
            .map(|exts| SpillSegment::from_extents(Arc::clone(&file), exts))
            .collect())
    }
}

/// Sequential reader over one LZ4-framed [`SpillSegment`] (single or multi-extent).
/// Decompresses one frame at a time into `buffer`; provides both low-level binary reads
/// (for [`sort_spill`] and group/row records) and whole-batch reads ([`decode_batch`]).
pub(crate) struct SpillBlockReader {
    file: Arc<File>,
    extents: smallvec::SmallVec<[SpillExtent; 2]>,
    extent_idx: usize,
    position: u64,
    end: u64,
    remaining_bytes: u64,
    buffer: Vec<u8>,
    compressed: Vec<u8>,
    at: usize,
}

impl SpillBlockReader {
    pub(crate) fn open(segment: SpillSegment) -> Self {
        let remaining_bytes = segment.total_bytes();
        let (position, end) = segment
            .extents
            .first()
            .map_or((0, 0), |ext| (ext.offset, ext.offset + ext.bytes));
        Self {
            file: segment.file,
            extents: segment.extents,
            extent_idx: 0,
            position,
            end,
            remaining_bytes,
            buffer: Vec::new(),
            compressed: Vec::new(),
            at: 0,
        }
    }

    #[inline]
    pub(crate) fn is_exhausted(&self) -> bool {
        self.at == self.buffer.len() && self.remaining_bytes == 0
    }

    /// Lower-bound remaining uncompressed bytes (exact within the current frame, plus at least
    /// `remaining_bytes` when compressed frames remain; used only as a corrupt-length sanity guard).
    fn max_plausible_len(&self) -> u64 {
        let in_buf = (self.buffer.len() - self.at) as u64;
        // LZ4 worst-case expansion ratio is ~255x; cap generously for corrupt-header defense
        // without rejecting highly compressible long strings spanning a single frame.
        in_buf.saturating_add(self.remaining_bytes.saturating_mul(256))
    }

    fn refill(&mut self) -> io::Result<()> {
        while self.position == self.end {
            self.extent_idx += 1;
            let Some(ext) = self.extents.get(self.extent_idx) else {
                return Err(io::ErrorKind::UnexpectedEof.into());
            };
            self.position = ext.offset;
            self.end = ext.offset + ext.bytes;
        }
        if self.end - self.position < 8 {
            return Err(corrupt("truncated frame header"));
        }
        let mut header = [0u8; 8];
        read_exact_at_offset(&self.file, self.position, &mut header)?;
        let raw_len = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        let stored_word = u32::from_le_bytes(header[4..8].try_into().unwrap());
        let is_compressed = (stored_word & FLAG_COMPRESSED) != 0;
        let stored_len = (stored_word & STORED_LEN_MASK) as usize;
        if raw_len == 0 || raw_len > MAX_FRAME_BYTES || stored_len as u64 > (self.end - self.position - 8) {
            return Err(corrupt("frame size out of bounds"));
        }

        if is_compressed {
            self.compressed.resize(stored_len, 0);
            read_exact_at_offset(&self.file, self.position + 8, &mut self.compressed)?;
            lz4_decompress(&self.compressed, raw_len, &mut self.buffer)?;
        } else {
            if stored_len != raw_len {
                return Err(corrupt("raw frame length mismatch"));
            }
            self.buffer.resize(raw_len, 0);
            read_exact_at_offset(&self.file, self.position + 8, &mut self.buffer)?;
        }
        let frame_bytes = 8 + stored_len as u64;
        self.position += frame_bytes;
        self.remaining_bytes -= frame_bytes;
        self.at = 0;
        Ok(())
    }

    #[inline]
    pub(crate) fn byte(&mut self) -> io::Result<u8> {
        if self.at == self.buffer.len() {
            self.refill()?;
        }
        let b = self.buffer[self.at];
        self.at += 1;
        Ok(b)
    }

    pub(crate) fn fill(&mut self, mut out: &mut [u8]) -> io::Result<()> {
        while !out.is_empty() {
            if self.at == self.buffer.len() {
                self.refill()?;
            }
            let count = out.len().min(self.buffer.len() - self.at);
            out[..count].copy_from_slice(&self.buffer[self.at..self.at + count]);
            self.at += count;
            out = &mut out[count..];
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn fixed<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        let mut bytes = [0u8; N];
        self.fill(&mut bytes)?;
        Ok(bytes)
    }

    fn varint_usize(&mut self) -> io::Result<usize> {
        let mut len = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.byte()?;
            len |= u64::from(b & 0x7F) << shift;
            if b & 0x80 == 0 {
                return usize::try_from(len).map_err(|_| corrupt("length"));
            }
        }
        Err(corrupt("length"))
    }

    pub(crate) fn len(&mut self) -> io::Result<usize> {
        let len = self.varint_usize()?;
        if (len as u64) <= self.max_plausible_len() {
            Ok(len)
        } else {
            Err(corrupt("length"))
        }
    }

    pub(crate) fn bytes(&mut self) -> io::Result<Vec<u8>> {
        let n = self.len()?;
        let mut buf = vec![0u8; n];
        self.fill(&mut buf)?;
        Ok(buf)
    }

    pub(crate) fn string(&mut self) -> io::Result<String> {
        let buf = self.bytes()?;
        String::from_utf8(buf).map_err(|_| corrupt("text"))
    }

    pub(crate) fn value(&mut self) -> io::Result<Value> {
        Ok(match self.byte()? {
            TAG_MISSING => Value::Missing,
            TAG_NULL => Value::Null,
            TAG_FALSE => Value::Boolean(false),
            TAG_TRUE => Value::Boolean(true),
            TAG_INT => Value::Int(i64::from_le_bytes(self.fixed()?)),
            TAG_FLOAT => Value::Float(OrderedFloat(f64::from_bits(u64::from_le_bytes(self.fixed()?)))),
            TAG_STRING => Value::String(self.string()?.into()),
            TAG_DATETIME => {
                let seconds = i64::from_le_bytes(self.fixed()?);
                let nanos = u32::from_le_bytes(self.fixed()?);
                let offset = i32::from_le_bytes(self.fixed()?);
                let offset = chrono::FixedOffset::east_opt(offset).ok_or_else(|| corrupt("offset"))?;
                let instant = chrono::DateTime::from_timestamp(seconds, nanos).ok_or_else(|| corrupt("timestamp"))?;
                Value::DateTime(instant.with_timezone(&offset))
            }
            TAG_HOST => {
                let hostname = self.string()?;
                let port = u16::from_le_bytes(self.fixed()?);
                Value::Host(Box::new(Host { hostname, port }))
            }
            TAG_HTTP_REQUEST => {
                let method = self.string()?;
                let url_raw = self.string()?;
                let version = self.string()?;
                Value::HttpRequest(Box::new(HttpRequest {
                    http_method: parse_http_method(&method).map_err(|_| corrupt("method"))?,
                    url_raw,
                    http_version: parse_http_version(&version).map_err(|_| corrupt("version"))?,
                }))
            }
            TAG_OBJECT => {
                let count = self.len()?;
                let mut fields = LinkedHashMap::with_capacity(count);
                for _ in 0..count {
                    let name = self.string()?;
                    fields.insert(name, self.value()?);
                }
                Value::Object(Box::new(fields))
            }
            TAG_ARRAY => {
                let count = self.len()?;
                let mut values = Vec::with_capacity(count);
                for _ in 0..count {
                    values.push(self.value()?);
                }
                Value::Array(values)
            }
            _ => return Err(corrupt("tag")),
        })
    }
}

// ---------------------------------------------------------------------------
// Lossless binary Value helpers
// ---------------------------------------------------------------------------

/// Unsigned LEB128.
#[inline]
pub(crate) fn put_len(out: &mut Vec<u8>, mut len: usize) {
    while len >= 0x80 {
        out.push(len as u8 | 0x80);
        len >>= 7;
    }
    out.push(len as u8);
}

#[inline]
pub(crate) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_len(out, bytes.len());
    out.extend_from_slice(bytes);
}

/// A string cell, as `encode_value(&Value::String(..))` writes it.
#[inline]
pub(crate) fn put_string(out: &mut Vec<u8>, text: &str) {
    out.push(TAG_STRING);
    put_bytes(out, text.as_bytes());
}

pub(crate) fn encode_value(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Missing => out.push(TAG_MISSING),
        Value::Null => out.push(TAG_NULL),
        Value::Boolean(false) => out.push(TAG_FALSE),
        Value::Boolean(true) => out.push(TAG_TRUE),
        Value::Int(value) => {
            out.push(TAG_INT);
            out.extend_from_slice(&value.to_le_bytes());
        }
        Value::Float(value) => {
            out.push(TAG_FLOAT);
            out.extend_from_slice(&value.to_bits().to_le_bytes());
        }
        Value::String(text) => put_string(out, text),
        Value::DateTime(value) => {
            out.push(TAG_DATETIME);
            out.extend_from_slice(&value.timestamp().to_le_bytes());
            out.extend_from_slice(&value.timestamp_subsec_nanos().to_le_bytes());
            out.extend_from_slice(&value.offset().local_minus_utc().to_le_bytes());
        }
        Value::Host(host) => {
            out.push(TAG_HOST);
            put_bytes(out, host.hostname.as_bytes());
            out.extend_from_slice(&host.port.to_le_bytes());
        }
        Value::HttpRequest(request) => {
            out.push(TAG_HTTP_REQUEST);
            put_bytes(out, request.http_method.as_bytes());
            put_bytes(out, request.url_raw.as_bytes());
            put_bytes(out, request.http_version.as_bytes());
        }
        Value::Object(fields) => {
            out.push(TAG_OBJECT);
            put_len(out, fields.len());
            for (name, value) in fields.iter() {
                put_bytes(out, name.as_bytes());
                encode_value(value, out);
            }
        }
        Value::Array(values) => {
            out.push(TAG_ARRAY);
            put_len(out, values.len());
            for value in values {
                encode_value(value, out);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Columnar ColumnBatch codec (compacts active rows; preserves TypedColumns lossless)
// ---------------------------------------------------------------------------

fn encode_bitmap(bm: &Bitmap, len: usize, out: &mut Vec<u8>) {
    let words = len.div_ceil(64);
    for w in 0..words {
        let word = bm.words.get(w).copied().unwrap_or(0);
        out.extend_from_slice(&word.to_le_bytes());
    }
}

fn decode_bitmap(reader: &mut SpillBlockReader, len: usize) -> io::Result<Bitmap> {
    let word_count = len.div_ceil(64);
    let mut words = Vec::with_capacity(word_count);
    for _ in 0..word_count {
        words.push(u64::from_le_bytes(reader.fixed()?));
    }
    let remainder = len % 64;
    if remainder > 0 && !words.is_empty() {
        let last = words.len() - 1;
        words[last] &= (1u64 << remainder) - 1;
    }
    Ok(Bitmap { words })
}

fn compact_bitmap(src: &Bitmap, active_rows: &[usize]) -> Bitmap {
    let mut bm = Bitmap::all_unset(active_rows.len());
    for (dst_idx, &src_row) in active_rows.iter().enumerate() {
        if src.is_set(src_row) {
            bm.set(dst_idx);
        }
    }
    bm
}

/// Encode the selected rows of `batch` into `out` in a compact columnar format.
/// If `rows` is `None`, encodes every active row according to `batch.selection`; if `Some(slice)`,
/// encodes only those row indices (used when scattering a batch across hash partitions).
pub(crate) fn encode_batch_rows(batch: &ColumnBatch, rows: Option<&[usize]>, out: &mut Vec<u8>) {
    let owned_active: Vec<usize>;
    let active: &[usize] = match rows {
        Some(slice) => slice,
        None => match &batch.selection {
            SelectionVector::All => {
                // Fast uncompacted path: serialize directly without building an index vector.
                encode_full_batch(batch, out);
                return;
            }
            SelectionVector::Bitmap(bm) => {
                owned_active = (0..batch.len).filter(|&r| bm.is_set(r)).collect();
                &owned_active
            }
        },
    };
    let n = active.len();
    put_len(out, n);
    put_len(out, batch.columns.len());
    if n == 0 {
        return;
    }

    for col in &batch.columns {
        match col {
            TypedColumn::Int64 { data, null, missing } => {
                out.push(COL_INT64);
                encode_bitmap(&compact_bitmap(null, active), n, out);
                encode_bitmap(&compact_bitmap(missing, active), n, out);
                for &r in active {
                    out.extend_from_slice(&data[r].to_le_bytes());
                }
            }
            TypedColumn::Float64 { data, null, missing } => {
                out.push(COL_FLOAT64);
                encode_bitmap(&compact_bitmap(null, active), n, out);
                encode_bitmap(&compact_bitmap(missing, active), n, out);
                for &r in active {
                    out.extend_from_slice(&data[r].to_bits().to_le_bytes());
                }
            }
            TypedColumn::Boolean { data, null, missing } => {
                out.push(COL_BOOLEAN);
                encode_bitmap(&compact_bitmap(null, active), n, out);
                encode_bitmap(&compact_bitmap(missing, active), n, out);
                encode_bitmap(&compact_bitmap(data, active), n, out);
            }
            TypedColumn::Utf8 {
                data,
                offsets,
                null,
                missing,
            } => {
                out.push(COL_UTF8);
                encode_bitmap(&compact_bitmap(null, active), n, out);
                encode_bitmap(&compact_bitmap(missing, active), n, out);
                let mut total_bytes: usize = 0;
                for &r in active {
                    if missing.is_set(r) && null.is_set(r) {
                        total_bytes += (offsets[r + 1] - offsets[r]) as usize;
                    }
                }
                let mut cur: u32 = 0;
                out.extend_from_slice(&cur.to_le_bytes());
                for &r in active {
                    if missing.is_set(r) && null.is_set(r) {
                        cur += offsets[r + 1] - offsets[r];
                    }
                    out.extend_from_slice(&cur.to_le_bytes());
                }
                put_len(out, total_bytes);
                for &r in active {
                    if missing.is_set(r) && null.is_set(r) {
                        out.extend_from_slice(&data[offsets[r] as usize..offsets[r + 1] as usize]);
                    }
                }
            }
            TypedColumn::DictUtf8 {
                dict_data,
                dict_offsets,
                codes,
                null,
                missing,
            } => {
                out.push(COL_DICT_UTF8);
                encode_bitmap(&compact_bitmap(null, active), n, out);
                encode_bitmap(&compact_bitmap(missing, active), n, out);
                put_len(out, dict_offsets.len());
                for &off in dict_offsets.iter() {
                    out.extend_from_slice(&off.to_le_bytes());
                }
                put_bytes(out, dict_data);
                for &r in active {
                    out.extend_from_slice(&codes[r].to_le_bytes());
                }
            }
            TypedColumn::DateTime { data, null, missing } => {
                out.push(COL_DATETIME);
                encode_bitmap(&compact_bitmap(null, active), n, out);
                encode_bitmap(&compact_bitmap(missing, active), n, out);
                for &r in active {
                    out.extend_from_slice(&data[r].to_le_bytes());
                }
            }
            TypedColumn::Mixed { data, null, missing } => {
                out.push(COL_MIXED);
                encode_bitmap(&compact_bitmap(null, active), n, out);
                encode_bitmap(&compact_bitmap(missing, active), n, out);
                for &r in active {
                    if missing.is_set(r) && null.is_set(r) {
                        encode_value(&data[r], out);
                    }
                }
            }
        }
    }
}

fn encode_full_batch(batch: &ColumnBatch, out: &mut Vec<u8>) {
    let n = batch.len;
    put_len(out, n);
    put_len(out, batch.columns.len());
    if n == 0 {
        return;
    }
    for col in &batch.columns {
        match col {
            TypedColumn::Int64 { data, null, missing } => {
                out.push(COL_INT64);
                encode_bitmap(null, n, out);
                encode_bitmap(missing, n, out);
                for &v in &data[..n] {
                    out.extend_from_slice(&v.to_le_bytes());
                }
            }
            TypedColumn::Float64 { data, null, missing } => {
                out.push(COL_FLOAT64);
                encode_bitmap(null, n, out);
                encode_bitmap(missing, n, out);
                for &v in &data[..n] {
                    out.extend_from_slice(&v.to_bits().to_le_bytes());
                }
            }
            TypedColumn::Boolean { data, null, missing } => {
                out.push(COL_BOOLEAN);
                encode_bitmap(null, n, out);
                encode_bitmap(missing, n, out);
                encode_bitmap(data, n, out);
            }
            TypedColumn::Utf8 {
                data,
                offsets,
                null,
                missing,
            } => {
                out.push(COL_UTF8);
                encode_bitmap(null, n, out);
                encode_bitmap(missing, n, out);
                let base = offsets[0];
                for &off in &offsets[..=n] {
                    out.extend_from_slice(&(off - base).to_le_bytes());
                }
                let start = base as usize;
                let end = offsets[n] as usize;
                put_bytes(out, &data[start..end]);
            }
            TypedColumn::DictUtf8 {
                dict_data,
                dict_offsets,
                codes,
                null,
                missing,
            } => {
                out.push(COL_DICT_UTF8);
                encode_bitmap(null, n, out);
                encode_bitmap(missing, n, out);
                put_len(out, dict_offsets.len());
                for &off in dict_offsets.iter() {
                    out.extend_from_slice(&off.to_le_bytes());
                }
                put_bytes(out, dict_data);
                for &c in &codes[..n] {
                    out.extend_from_slice(&c.to_le_bytes());
                }
            }
            TypedColumn::DateTime { data, null, missing } => {
                out.push(COL_DATETIME);
                encode_bitmap(null, n, out);
                encode_bitmap(missing, n, out);
                for &v in &data[..n] {
                    out.extend_from_slice(&v.to_le_bytes());
                }
            }
            TypedColumn::Mixed { data, null, missing } => {
                out.push(COL_MIXED);
                encode_bitmap(null, n, out);
                encode_bitmap(missing, n, out);
                for (r, val) in data.iter().take(n).enumerate() {
                    if missing.is_set(r) && null.is_set(r) {
                        encode_value(val, out);
                    }
                }
            }
        }
    }
}

/// Decode one columnar [`ColumnBatch`] written by [`encode_batch_rows`].
pub(crate) fn decode_batch(reader: &mut SpillBlockReader, names: Vec<String>) -> io::Result<ColumnBatch> {
    let n = reader.varint_usize()?;
    let num_cols = reader.varint_usize()?;
    if num_cols != names.len() {
        return Err(corrupt("batch column count mismatch"));
    }
    // Every encoded column carries at least a 1-byte tag plus two 64-bit-aligned bitmaps
    // (`null` and `missing`, 16 bytes per 64 rows). Validate `n` against that true minimum
    // rather than assuming >= 1 byte/row, so dense bit-packed batches (e.g. 1-col Boolean
    // or all-NULL Mixed, 0.25-0.375 B/row) and 0-column batches are never rejected as corrupt.
    if num_cols > 0 && n > 0 {
        let bitmap_bytes_per_col = (n.div_ceil(64) as u64).saturating_mul(16);
        let min_bytes = (num_cols as u64).saturating_mul(1u64.saturating_add(bitmap_bytes_per_col));
        if min_bytes > reader.max_plausible_len() {
            return Err(corrupt("length"));
        }
    }
    let mut columns = Vec::with_capacity(num_cols);
    if n == 0 {
        for _ in 0..num_cols {
            columns.push(TypedColumn::Mixed {
                data: Vec::new(),
                null: Bitmap::all_unset(0),
                missing: Bitmap::all_unset(0),
            });
        }
        return Ok(ColumnBatch {
            columns,
            names,
            selection: SelectionVector::All,
            len: 0,
        });
    }

    for _ in 0..num_cols {
        let tag = reader.byte()?;
        let null = decode_bitmap(reader, n)?;
        let missing = decode_bitmap(reader, n)?;
        let col = match tag {
            COL_INT64 => {
                let mut data = Vec::with_capacity(n);
                for _ in 0..n {
                    data.push(i64::from_le_bytes(reader.fixed()?));
                }
                TypedColumn::Int64 {
                    data: PaddedVec::from_vec(data),
                    null,
                    missing,
                }
            }
            COL_FLOAT64 => {
                let mut data = Vec::with_capacity(n);
                for _ in 0..n {
                    data.push(f64::from_bits(u64::from_le_bytes(reader.fixed()?)));
                }
                TypedColumn::Float64 {
                    data: PaddedVec::from_vec(data),
                    null,
                    missing,
                }
            }
            COL_BOOLEAN => {
                let data = decode_bitmap(reader, n)?;
                TypedColumn::Boolean { data, null, missing }
            }
            COL_UTF8 => {
                let mut offsets = Vec::with_capacity(n + 1);
                for _ in 0..=n {
                    offsets.push(u32::from_le_bytes(reader.fixed()?));
                }
                let data = reader.bytes()?;
                TypedColumn::Utf8 {
                    data: PaddedVec::from_vec(data),
                    offsets: PaddedVec::from_vec(offsets),
                    null,
                    missing,
                }
            }
            COL_DICT_UTF8 => {
                let offset_count = reader.len()?;
                let mut dict_offsets = Vec::with_capacity(offset_count);
                for _ in 0..offset_count {
                    dict_offsets.push(u32::from_le_bytes(reader.fixed()?));
                }
                let dict_data = reader.bytes()?;
                let mut codes = Vec::with_capacity(n);
                for _ in 0..n {
                    codes.push(u16::from_le_bytes(reader.fixed()?));
                }
                TypedColumn::DictUtf8 {
                    dict_data: PaddedVec::from_vec(dict_data),
                    dict_offsets: PaddedVec::from_vec(dict_offsets),
                    codes: PaddedVec::from_vec(codes),
                    null,
                    missing,
                }
            }
            COL_DATETIME => {
                let mut data = Vec::with_capacity(n);
                for _ in 0..n {
                    data.push(i64::from_le_bytes(reader.fixed()?));
                }
                TypedColumn::DateTime {
                    data: PaddedVec::from_vec(data),
                    null,
                    missing,
                }
            }
            COL_MIXED => {
                let mut data = Vec::with_capacity(n);
                for r in 0..n {
                    if !missing.is_set(r) {
                        data.push(Value::Missing);
                    } else if !null.is_set(r) {
                        data.push(Value::Null);
                    } else {
                        data.push(reader.value()?);
                    }
                }
                TypedColumn::Mixed { data, null, missing }
            }
            _ => return Err(corrupt("column tag")),
        };
        columns.push(col);
    }

    Ok(ColumnBatch {
        columns,
        names,
        selection: SelectionVector::All,
        len: n,
    })
}

/// Compute a deterministic 64-bit hash of `key_bytes` salted by `seed` for recursive hash
/// partitioning (identical key bytes always map to the same partition at any recursion depth).
#[inline]
pub(crate) fn partition_hash(key_bytes: &[u8], seed: u64) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325_u64 ^ seed.wrapping_mul(0x9e37_79b9_7f4a_7c15_u64);
    for &b in key_bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3_u64);
    }
    // Final avalanche (Murmur3 fmix64) so high/low bits are well-distributed for `% P`.
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd_u64);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53_u64);
    h ^ (h >> 33)
}

const SPILL_SCHEMA_DRAIN_ROWS: usize = 4096;

/// Shared merged-run drain for spilled row streams tagged with `(seq, schema_id, values)`.
///
/// Groups consecutive rows that share the same `schema_id` and column count into dense
/// `TypedColumn::Mixed` batches bounded by `max_batch_bytes`, and surfaces any deferred
/// child `pending_error` only after all valid prefix rows have drained.
pub(crate) struct SpilledSchemaRowDrain {
    merge: Option<crate::execution::sort_spill::RunMerge<(u64, u32, Vec<Value>)>>,
    schemas: Vec<Vec<String>>,
    peeked: Option<(u64, u32, Vec<Value>)>,
    max_batch_bytes: usize,
    pending_error: Option<StreamError>,
    done: bool,
}

impl SpilledSchemaRowDrain {
    pub(crate) fn empty() -> Self {
        Self {
            merge: None,
            schemas: Vec::new(),
            peeked: None,
            max_batch_bytes: 0,
            pending_error: None,
            done: true,
        }
    }

    pub(crate) fn new(
        merge: Option<crate::execution::sort_spill::RunMerge<(u64, u32, Vec<Value>)>>,
        schemas: Vec<Vec<String>>,
        max_batch_bytes: usize,
        pending_error: Option<StreamError>,
    ) -> Self {
        let done = merge.is_none() && pending_error.is_none();
        Self {
            merge,
            schemas,
            peeked: None,
            max_batch_bytes,
            pending_error,
            done,
        }
    }

    pub(crate) fn next_batch(&mut self, default_names: &[String]) -> StreamResult<Option<ColumnBatch>> {
        if self.done {
            return Ok(None);
        }
        let Some(merge) = self.merge.as_mut() else {
            self.done = true;
            if let Some(err) = self.pending_error.take() {
                return Err(err);
            }
            return Ok(None);
        };
        let first = match self.peeked.take() {
            Some(row) => row,
            None => match merge.next()? {
                Some(row) => row,
                None => {
                    self.done = true;
                    self.merge = None;
                    if let Some(err) = self.pending_error.take() {
                        return Err(err);
                    }
                    return Ok(None);
                }
            },
        };
        let target_sid = first.1;
        let num_cols = first.2.len();
        let mut batch_bytes: usize = first
            .2
            .iter()
            .map(|v| std::mem::size_of::<Value>() + crate::execution::memory::estimate_value(v))
            .sum();
        let mut cols: Vec<Vec<Value>> = (0..num_cols).map(|_| Vec::new()).collect();
        for (col, val) in cols.iter_mut().zip(first.2) {
            col.push(val);
        }
        let mut row_count = 1usize;
        while row_count < SPILL_SCHEMA_DRAIN_ROWS && batch_bytes < self.max_batch_bytes {
            match merge.next()? {
                Some(row) if row.1 == target_sid && row.2.len() == num_cols => {
                    for val in &row.2 {
                        batch_bytes = batch_bytes.saturating_add(
                            std::mem::size_of::<Value>() + crate::execution::memory::estimate_value(val),
                        );
                    }
                    for (col, val) in cols.iter_mut().zip(row.2) {
                        col.push(val);
                    }
                    row_count += 1;
                }
                Some(other) => {
                    self.peeked = Some(other);
                    break;
                }
                None => {
                    self.merge = None;
                    if self.pending_error.is_none() {
                        self.done = true;
                    }
                    break;
                }
            }
        }
        let names = self
            .schemas
            .get(target_sid as usize)
            .cloned()
            .unwrap_or_else(|| default_names.to_vec());
        Ok(Some(ColumnBatch::from_mixed_columns(cols, names, row_count)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::batch::BatchToRowAdapter;
    use proptest::prelude::*;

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
