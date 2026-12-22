//! Rows that a writer has to see whole before it writes the first one.
//!
//! A table measures every cell for the width of its column, and a CSV whose records bring
//! their own fields learns its columns from them. Both keep their rows here, as formatted
//! cells: in memory up to a cap, past it in an LZ4-compressed temporary file, so that
//! `--max-memory` bounds what a large result holds. The file is written and read with the one
//! encoding of the row type ([`SpillRow`]).

use crate::execution::memory::MemoryTracker;
use crate::execution::sort_spill::SpillRow;
use crate::execution::spill::{SpillBlockReader, SpillBlockWriter, put_bytes, put_len, spill_io_error};
use crate::execution::types::StreamResult;
use std::io;

/// What the rows may take in memory without `--max-memory`.
const DEFAULT_CAP: usize = 16 * 1024 * 1024;
/// What they may take under a budget: half of it, but no less than this.
const MIN_CAP: usize = 64 * 1024;
/// Bytes of encoded rows per compressed block of the file.
const BLOCK_BYTES: usize = 64 * 1024;

/// The formatted cells of one row.
pub(super) type Cells = Vec<String>;

impl SpillRow for Cells {
    fn encode(&self, out: &mut Vec<u8>) {
        put_len(out, self.len());
        for cell in self {
            put_bytes(out, cell.as_bytes());
        }
    }

    fn decode(reader: &mut SpillBlockReader) -> io::Result<Self> {
        let count = reader.len()?;
        let mut row = Vec::with_capacity(count);
        for _ in 0..count {
            row.push(reader.string()?);
        }
        Ok(row)
    }
}

/// A row kept in a [`RowBuffer`]: knows how to serialize for spilling and how many resident
/// bytes (including reserved heap capacity) it holds in memory.
pub(super) trait BufferedRow: SpillRow {
    fn memory_bytes(&self) -> usize;
}

impl BufferedRow for Cells {
    fn memory_bytes(&self) -> usize {
        let vec_heap = self.capacity().saturating_mul(std::mem::size_of::<String>());
        let own = std::mem::size_of::<Self>().saturating_add(vec_heap);
        self.iter()
            .fold(own, |bytes, cell| bytes.saturating_add(cell.capacity()))
    }
}

/// Rows kept until all of them are known. They come back in the order they went in.
pub(super) struct RowBuffer<T> {
    rows: Vec<T>,
    bytes: usize,
    cap: usize,
    /// Every row, once they no longer fit under the cap.
    file: Option<SpillBlockWriter>,
}

impl<T: BufferedRow> RowBuffer<T> {
    pub(super) fn new(max_memory: Option<usize>) -> Self {
        Self::with_cap(max_memory.map_or(DEFAULT_CAP, |budget| (budget / 2).max(MIN_CAP)))
    }

    pub(super) fn with_cap(cap: usize) -> Self {
        Self {
            rows: Vec::new(),
            bytes: 0,
            cap,
            file: None,
        }
    }

    /// Whether no row was pushed.
    pub(super) fn is_empty(&self) -> bool {
        self.rows.is_empty() && self.file.is_none()
    }

    /// Whether buffered rows have spilled to temporary storage.
    #[cfg(test)]
    pub(super) fn has_spilled(&self) -> bool {
        self.file.is_some()
    }

    /// Keeps `row`, accounting for its own memory usage. The first row that does not fit under
    /// the cap beside the rows before it moves them to the file, and follows them there with every
    /// later row. A single row is kept in memory whatever its size.
    pub(super) fn push(&mut self, row: T) -> StreamResult<()> {
        if self.file.is_none() {
            let bytes = row.memory_bytes();
            if self.rows.is_empty() || self.bytes.saturating_add(bytes) <= self.cap {
                self.bytes = self.bytes.saturating_add(bytes);
                self.rows.push(row);
                return Ok(());
            }
            let mut file = SpillBlockWriter::create(&MemoryTracker::default(), BLOCK_BYTES)?;
            for kept in std::mem::take(&mut self.rows) {
                kept.encode(file.buf());
                file.maybe_flush()?;
            }
            self.bytes = 0;
            self.file = Some(file);
        }
        if let Some(file) = self.file.as_mut() {
            row.encode(file.buf());
            file.maybe_flush()?;
        }
        Ok(())
    }

    /// The rows, oldest first.
    pub(super) fn into_rows(self) -> StreamResult<Rows<T>> {
        let file = match self.file {
            Some(file) => file.finish()?.map(SpillBlockReader::open),
            None => None,
        };
        Ok(Rows {
            memory: self.rows.into_iter(),
            file,
        })
    }
}

/// The rows of a [`RowBuffer`]: those in memory, or those of its file.
pub(super) struct Rows<T> {
    memory: std::vec::IntoIter<T>,
    file: Option<SpillBlockReader>,
}

impl<T: SpillRow> Iterator for Rows<T> {
    type Item = StreamResult<T>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(row) = self.memory.next() {
            return Some(Ok(row));
        }
        let file = self.file.as_mut()?;
        (!file.is_exhausted()).then(|| T::decode(file).map_err(spill_io_error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(id: usize) -> Cells {
        vec![
            id.to_string(),
            format!("cell-{id}"),
            String::new(),
            "臺灣 🦀".to_string(),
        ]
    }

    fn pushed(cap: usize, count: usize) -> RowBuffer<Cells> {
        let mut buffer = RowBuffer::with_cap(cap);
        for id in 0..count {
            buffer.push(row(id)).unwrap();
        }
        buffer
    }

    fn rows(buffer: RowBuffer<Cells>) -> Vec<Cells> {
        buffer.into_rows().unwrap().collect::<StreamResult<_>>().unwrap()
    }

    #[test]
    fn rows_under_the_cap_stay_in_memory_and_keep_their_order() {
        let buffer = pushed(1 << 20, 100);
        assert!(buffer.file.is_none() && !buffer.is_empty());
        assert_eq!(rows(buffer), (0..100).map(row).collect::<Vec<_>>());
    }

    #[test]
    fn rows_past_the_cap_all_go_to_the_file_and_keep_their_order() {
        // The cap holds a few rows; the blocks of the file hold a few thousand.
        let cap = 4 * row(0).memory_bytes();
        for count in [5, 6, 20_000] {
            let buffer = pushed(cap, count);
            assert!(
                buffer.file.is_some() && buffer.rows.is_empty() && !buffer.is_empty(),
                "{count} rows"
            );
            assert!(rows(buffer) == (0..count).map(row).collect::<Vec<_>>(), "{count} rows");
        }
        // Exactly what fits is not moved.
        let buffer = pushed(cap, 4);
        assert!(buffer.file.is_none());
        assert_eq!(rows(buffer).len(), 4);
    }

    #[test]
    fn a_row_larger_than_the_cap_is_kept_until_another_comes() {
        let mut buffer = pushed(1, 1);
        assert!(buffer.file.is_none());
        buffer.push(Vec::new()).unwrap();
        assert!(buffer.file.is_some());
        assert_eq!(rows(buffer), [row(0), Vec::new()]);
        let none = pushed(1, 0);
        assert!(none.is_empty() && rows(none).is_empty());
    }

    #[test]
    fn the_cap_is_half_of_the_budget_within_its_bounds() {
        let cap = |budget| RowBuffer::<Cells>::new(budget).cap;
        assert_eq!(cap(None), 16 * 1024 * 1024);
        assert_eq!(cap(Some(1024 * 1024)), 512 * 1024);
        assert_eq!(cap(Some(100 * 1024)), 64 * 1024);
        assert_eq!(cap(Some(0)), 64 * 1024);
    }

    #[test]
    fn reserved_vec_and_string_capacity_is_charged_and_triggers_spill() {
        let mut wide_vec = Cells::with_capacity(1024);
        wide_vec.push("x".to_string());
        assert!(
            wide_vec.memory_bytes() >= 1024 * std::mem::size_of::<String>(),
            "reserved Vec capacity must be charged, got {}",
            wide_vec.memory_bytes()
        );
        let mut wide_str = String::with_capacity(4096);
        wide_str.push('a');
        let str_row = vec![wide_str];
        assert!(
            str_row.memory_bytes() >= 4096,
            "reserved String capacity must be charged, got {}",
            str_row.memory_bytes()
        );

        // Over-allocated sparse rows must spill well before holding unbounded capacity in memory.
        let mut buffer = RowBuffer::<Cells>::with_cap(64 * 1024);
        for _ in 0..8 {
            let mut sparse = Cells::with_capacity(1024);
            sparse.push("1".to_string());
            buffer.push(sparse).unwrap();
        }
        assert!(buffer.has_spilled(), "over-allocated Vec capacity must trigger spill");
        assert_eq!(rows(buffer).len(), 8);
    }
}
