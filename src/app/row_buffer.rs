//! Rows that a writer has to see whole before it writes the first one.
//!
//! A table measures every cell for the width of its column, and a CSV whose records bring
//! their own fields learns its columns from them. Both keep their rows here, as formatted
//! cells: in memory up to a cap, past it in an LZ4-compressed temporary file, so that
//! `--max-memory` bounds what a large result holds. The file is written and read with the one
//! encoding of the row type ([`SpillRow`]).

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

/// The memory that a row of cells takes.
pub(super) fn cells_bytes(row: &[String]) -> usize {
    let own = std::mem::size_of::<Cells>() + std::mem::size_of_val(row);
    row.iter().fold(own, |bytes, cell| bytes.saturating_add(cell.len()))
}

/// Rows kept until all of them are known. They come back in the order they went in.
pub(super) struct RowBuffer<T> {
    rows: Vec<T>,
    bytes: usize,
    cap: usize,
    /// Every row, once they no longer fit under the cap.
    file: Option<SpillBlockWriter>,
}

impl<T: SpillRow> RowBuffer<T> {
    pub(super) fn new(max_memory: Option<usize>) -> Self {
        Self::with_cap(max_memory.map_or(DEFAULT_CAP, |budget| (budget / 2).max(MIN_CAP)))
    }

    fn with_cap(cap: usize) -> Self {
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

    /// Keeps `row`, which takes `bytes` of memory. The first row that does not fit under the
    /// cap beside the rows before it moves them to the file, and follows them there with every
    /// later row. A single row is kept in memory whatever its size.
    pub(super) fn push(&mut self, row: T, bytes: usize) -> StreamResult<()> {
        if self.file.is_none() {
            if self.rows.is_empty() || self.bytes.saturating_add(bytes) <= self.cap {
                self.bytes = self.bytes.saturating_add(bytes);
                self.rows.push(row);
                return Ok(());
            }
            let mut file = SpillBlockWriter::create(BLOCK_BYTES)?;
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
            let cells = row(id);
            let bytes = cells_bytes(&cells);
            buffer.push(cells, bytes).unwrap();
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
        let cap = 4 * cells_bytes(&row(0));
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
        buffer.push(Vec::new(), cells_bytes(&[])).unwrap();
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
}
