//! Framed LZ4 block compression and positional temporary-file I/O for external spill.

use super::{FLAG_COMPRESSED, FRAME_HEADER_BYTES, MAX_FRAME_BYTES, STORED_LEN_MASK, corrupt, spill_io_error};
use crate::execution::memory::MemoryTracker;
use crate::execution::probe::{FileProbe, Part, Place};
use crate::execution::types::StreamResult;
use std::fs::File;
use std::io;
#[cfg(not(unix))]
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;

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

/// The CRC-32 of a frame as it is stored: its two lengths and its payload.
fn frame_checksum(lengths: &[u8], payload: &[u8]) -> u32 {
    let mut crc = flate2::Crc::new();
    crc.update(lengths);
    crc.update(payload);
    crc.sum()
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
// Framed compressed spill segments (each pass/worker shares one Arc<TempFile>)
// ---------------------------------------------------------------------------

// These go on after a short or an interrupted system call. They take any `FileExt`, and not only a
// `File`, so that a test can have a system call end like that and still run this very code.

#[cfg(unix)]
#[inline]
pub(crate) fn read_exact_at_offset(
    file: &impl std::os::unix::fs::FileExt,
    offset: u64,
    buf: &mut [u8],
) -> io::Result<()> {
    file.read_exact_at(buf, offset)
}

#[cfg(windows)]
pub(crate) fn read_exact_at_offset(
    file: &impl std::os::windows::fs::FileExt,
    mut offset: u64,
    mut buf: &mut [u8],
) -> io::Result<()> {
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
pub(crate) fn read_exact_at_offset(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    let _guard = FALLBACK_IO_LOCK.lock().unwrap();
    let mut f = file;
    f.seek(SeekFrom::Start(offset))?;
    f.read_exact(buf)
}

#[cfg(unix)]
#[inline]
pub(crate) fn write_all_at_offset(file: &impl std::os::unix::fs::FileExt, offset: u64, buf: &[u8]) -> io::Result<()> {
    file.write_all_at(buf, offset)
}

#[cfg(windows)]
pub(crate) fn write_all_at_offset(
    file: &impl std::os::windows::fs::FileExt,
    mut offset: u64,
    mut buf: &[u8],
) -> io::Result<()> {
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
pub(crate) fn write_all_at_offset(file: &File, offset: u64, buf: &[u8]) -> io::Result<()> {
    let _guard = FALLBACK_IO_LOCK.lock().unwrap();
    let mut f = file;
    f.seek(SeekFrom::Start(offset))?;
    f.write_all(buf)
}

/// An anonymous temporary file of one query. It is closed, and its disk space is free again, when the
/// last segment of it is dropped.
#[derive(Debug)]
pub(crate) struct TempFile {
    file: File,
    probe: FileProbe,
}

impl TempFile {
    fn create(memory: &MemoryTracker) -> io::Result<Self> {
        let (file, probe) = memory.probe().make_file(tempfile::tempfile)?;
        Ok(Self { file, probe })
    }

    #[inline]
    fn read_exact_at(&self, offset: u64, buf: &mut [u8], part: Part) -> io::Result<()> {
        self.probe.read(&self.file, offset, buf, part)
    }

    #[inline]
    fn write_all_at(&self, offset: u64, buf: &[u8], part: Part, place: Place) -> io::Result<()> {
        self.probe.write(&self.file, offset, buf, part, place)
    }

    #[cfg(test)]
    pub(super) fn read_for_test(&self, offset: u64, buf: &mut [u8]) {
        read_exact_at_offset(&self.file, offset, buf).unwrap();
    }

    #[cfg(test)]
    pub(super) fn write_for_test(&self, offset: u64, bytes: &[u8]) {
        write_all_at_offset(&self.file, offset, bytes).unwrap();
    }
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
/// ([`PartitionedSpillWriter`]) share a single `Arc<TempFile>` across all partitions and record each
/// flushed block's `(offset, bytes)` as an extent. Positional reads (`read_exact_at` on Unix)
/// let multiple threads read disjoint partitions from the same `Arc<TempFile>` concurrently.
#[derive(Clone, Debug)]
pub(crate) struct SpillSegment {
    pub(crate) file: Arc<TempFile>,
    pub(crate) extents: smallvec::SmallVec<[SpillExtent; 2]>,
}

impl SpillSegment {
    pub(crate) fn single(file: Arc<TempFile>, offset: u64, bytes: u64) -> Self {
        let mut extents = smallvec::SmallVec::new();
        if bytes > 0 {
            extents.push(SpillExtent { offset, bytes });
        }
        Self { file, extents }
    }

    pub(crate) fn from_extents(file: Arc<TempFile>, extents: smallvec::SmallVec<[SpillExtent; 2]>) -> Option<Self> {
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
    file: Arc<TempFile>,
    len: u64,
    /// Whose bytes the next frames hold. Nothing but a probe asks.
    place: Place,
}

impl SpillFile {
    /// A file of the query whose memory is `memory`.
    pub(crate) fn create(memory: &MemoryTracker) -> StreamResult<Self> {
        Ok(Self {
            file: Arc::new(TempFile::create(memory).map_err(spill_io_error)?),
            len: 0,
            place: Place::Whole,
        })
    }

    /// What is appended from now on belongs to `place`.
    #[inline]
    pub(crate) fn begin(&mut self, place: Place) {
        self.place = place;
    }

    pub(crate) fn len(&self) -> u64 {
        self.len
    }

    /// Reclaim trailing bytes written by an aborted run segment.
    pub(crate) fn truncate(&mut self, len: u64) {
        if len < self.len {
            let _ = self.file.file.set_len(len);
            self.len = len;
        }
    }

    #[cfg(test)]
    pub(crate) fn file(&self) -> Arc<TempFile> {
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
            let mut header = [0u8; FRAME_HEADER_BYTES];
            header[..4].copy_from_slice(&raw_len.to_le_bytes());
            header[4..8].copy_from_slice(&stored_word.to_le_bytes());
            let checksum = frame_checksum(&header[..8], payload);
            header[8..].copy_from_slice(&checksum.to_le_bytes());

            self.file.write_all_at(self.len, &header, Part::Header, self.place)?;
            let payload_at = self.len + FRAME_HEADER_BYTES as u64;
            self.file.write_all_at(payload_at, payload, Part::Payload, self.place)?;
            self.len = payload_at + payload.len() as u64;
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
                seg.file.read_exact_at(src_pos, &mut buf[..want], Part::Copy)?;
                self.file.write_all_at(self.len, &buf[..want], Part::Copy, self.place)?;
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
    pub(crate) fn create(memory: &MemoryTracker, flush_bytes: usize) -> StreamResult<Self> {
        Ok(Self {
            file: SpillFile::create(memory)?,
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
    pub(crate) fn create(memory: &MemoryTracker, num_parts: usize, flush_bytes: usize) -> StreamResult<Self> {
        Ok(Self {
            file: SpillFile::create(memory)?,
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
            self.file.begin(Place::Partition(part));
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
    file: Arc<TempFile>,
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
    pub(super) fn max_plausible_len(&self) -> u64 {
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
        let Some(room) = (self.end - self.position).checked_sub(FRAME_HEADER_BYTES as u64) else {
            return Err(corrupt("truncated frame header"));
        };
        let mut header = [0u8; FRAME_HEADER_BYTES];
        self.file.read_exact_at(self.position, &mut header, Part::Header)?;
        let raw_len = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        let stored_word = u32::from_le_bytes(header[4..8].try_into().unwrap());
        let checksum = u32::from_le_bytes(header[8..].try_into().unwrap());
        let is_compressed = (stored_word & FLAG_COMPRESSED) != 0;
        let stored_len = (stored_word & STORED_LEN_MASK) as usize;
        if raw_len == 0 || raw_len > MAX_FRAME_BYTES || stored_len as u64 > room {
            return Err(corrupt("frame size out of bounds"));
        }
        if !is_compressed && stored_len != raw_len {
            return Err(corrupt("raw frame length mismatch"));
        }

        let payload = if is_compressed {
            &mut self.compressed
        } else {
            &mut self.buffer
        };
        payload.resize(stored_len, 0);
        self.file
            .read_exact_at(self.position + FRAME_HEADER_BYTES as u64, payload, Part::Payload)?;
        if frame_checksum(&header[..8], payload) != checksum {
            return Err(corrupt("checksum"));
        }
        if is_compressed {
            lz4_decompress(&self.compressed, raw_len, &mut self.buffer)?;
        }
        let frame_bytes = (FRAME_HEADER_BYTES + stored_len) as u64;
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

    pub(super) fn varint_usize(&mut self) -> io::Result<usize> {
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

    pub(crate) fn skip(&mut self, mut n: usize) -> io::Result<()> {
        while n > 0 {
            if self.at == self.buffer.len() {
                self.refill()?;
            }
            let count = n.min(self.buffer.len() - self.at);
            self.at += count;
            n -= count;
        }
        Ok(())
    }

    pub(crate) fn bytes(&mut self) -> io::Result<Vec<u8>> {
        let n = self.len()?;
        let mut buf = vec![0u8; n];
        self.fill(&mut buf)?;
        Ok(buf)
    }

    pub(crate) fn read_bytes_into(&mut self, out: &mut Vec<u8>) -> io::Result<()> {
        let n = self.len()?;
        out.resize(n, 0);
        self.fill(out)
    }

    pub(crate) fn skip_bytes(&mut self) -> io::Result<()> {
        let n = self.len()?;
        self.skip(n)
    }

    pub(crate) fn string(&mut self) -> io::Result<String> {
        let buf = self.bytes()?;
        String::from_utf8(buf).map_err(|_| corrupt("text"))
    }
}
