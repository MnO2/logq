//! `SELECT *` over JSONL files with late materialization.
//!
//! The row pipeline decodes every line into a record — a map of all its fields — before the
//! WHERE has looked at it. Here the scan decodes only the columns the WHERE and the ORDER BY
//! read and keeps each row's line beside them (`JsonProjection::with_line`), the filter, the
//! sort and the top-N run as ordinary batch operators on those columns, and the full record is
//! decoded from its line only for the rows that reach the output: with the row reader's own
//! decoder, from the line `read_line` would have framed, so the record is the row reader's.
//!
//! The batch scan validates every consumed line in full, so the errors and their order are
//! those of the row pipeline as well. A LIMIT without ORDER BY is not planned this way: it must
//! not read past the rows it returns, which the row reader guarantees.

use crate::common::types::Value;
use crate::execution::batch::{BatchStream, ColumnBatch, ColumnValueRef};
use crate::execution::json_reader::RecordDecoder;
use crate::execution::stream::{Record, RecordStream};
use crate::execution::types::{StreamError, StreamResult};

/// Decodes the record of one row of a star batch from its line, the batch's last column.
pub(crate) fn decode_row(decoder: &mut RecordDecoder, batch: &ColumnBatch, row: usize) -> StreamResult<Record> {
    let missing_line = || StreamError::General("a SELECT * row lost its line".to_string());
    let cell = batch.columns.last().ok_or_else(missing_line)?.value_ref(row);
    let line = match &cell {
        ColumnValueRef::Utf8(line) => line.as_ref(),
        ColumnValueRef::Borrowed(Value::String(line)) => line.as_str(),
        ColumnValueRef::Owned(Value::String(line)) => line.as_str(),
        _ => return Err(missing_line()),
    };
    // The scan accepted this line, so the decoder does; anything else is a reader error.
    decoder
        .decode(line)
        .map(Record::new_with_variables)
        .map_err(|_| StreamError::Reader)
}

/// A decoder that keeps every field, as the row reader's does without a projection.
pub(crate) fn record_decoder() -> RecordDecoder {
    RecordDecoder::new(None)
}

/// The records of a stream of star batches, in order.
pub(crate) struct StarRecordStream {
    source: Box<dyn BatchStream>,
    batch: Option<ColumnBatch>,
    row: usize,
    decoder: RecordDecoder,
}

impl StarRecordStream {
    pub(crate) fn new(source: Box<dyn BatchStream>) -> Self {
        Self {
            source,
            batch: None,
            row: 0,
            decoder: record_decoder(),
        }
    }
}

impl RecordStream for StarRecordStream {
    fn next(&mut self) -> StreamResult<Option<Record>> {
        loop {
            if self.batch.is_none() {
                match self.source.next_batch()? {
                    Some(batch) => {
                        self.batch = Some(batch);
                        self.row = 0;
                    }
                    None => return Ok(None),
                }
            }
            let batch = self.batch.as_ref().expect("a batch was just taken");
            while self.row < batch.len {
                let row = self.row;
                self.row += 1;
                if batch.selection.is_active(row, batch.len) {
                    return decode_row(&mut self.decoder, batch, row).map(Some);
                }
            }
            self.batch = None;
        }
    }

    fn close(&self) {
        self.source.close();
    }
}
