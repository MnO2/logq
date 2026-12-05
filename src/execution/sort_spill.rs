//! External merge sort for `ORDER BY` under `--max-memory`.
//!
//! When the rows retained for a full sort no longer fit the budget, they are sorted and written
//! as one *run* to an anonymous temporary file, and collection continues with an empty store.
//! Runs are consecutive segments of the input in arrival order, each in stable sorted order. The
//! output is their k-way merge: the smallest head row wins, the lowest run index on ties — which
//! is the stable sort of the whole input (`kWayMerge_eq_stableSort` in `lean/Logq/Sort.lean`;
//! the heap picks that row, `kWayMerge_heap_unique`). With more runs than the merge may read at
//! once, consecutive groups are first merged into longer runs, group order kept
//! (`kWayMerge_passes`).
//!
//! Rows are stored in a lossless self-describing encoding of [`Value`]: MISSING and NULL stay
//! distinct, floats keep their bits, timestamps their nanoseconds and offset, objects their key
//! order. The file is created unnamed in the system temporary directory (`TMPDIR`), so it is
//! removed by the operating system when the query ends, however it ends. Space of merged runs
//! is not reclaimed before that.

use crate::common::types::{Host, HttpRequest, Value, parse_http_method, parse_http_version};
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_record};
use crate::execution::prefix_sort::{PrefixSortEncoder, compare_records};
use crate::execution::stream::{Record, RecordStream};
use crate::execution::types::{Ordering, StreamError, StreamResult};
use crate::syntax::ast::PathExpr;
use linked_hash_map::LinkedHashMap;
use ordered_float::OrderedFloat;
use std::cmp::Ordering as CmpOrdering;
use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::sync::Arc;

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

/// The smallest read buffer a run may get; below it the budget cannot hold a merge.
const MIN_BUFFER_BYTES: usize = 4 * 1024;
const MAX_BUFFER_BYTES: usize = 1024 * 1024;
/// Read buffer per run when no budget limits the merge (only reachable through the test hook).
const DEFAULT_BUFFER_BYTES: usize = 64 * 1024;
/// Most runs read by one merge.
const MAX_FAN_IN: usize = 128;

fn io_error(error: io::Error) -> StreamError {
    StreamError::General(format!("temporary sort file: {error}"))
}

fn corrupt(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("corrupt run ({what})"))
}

/// Unsigned LEB128.
pub(crate) fn put_len(out: &mut Vec<u8>, mut len: usize) {
    while len >= 0x80 {
        out.push(len as u8 | 0x80);
        len >>= 7;
    }
    out.push(len as u8);
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_len(out, bytes.len());
    out.extend_from_slice(bytes);
}

/// A string cell, as `encode_value(&Value::String(..))` writes it.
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
            // Kept as stored: a leap second is a nanosecond count of 10^9 or more.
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

/// The `ORDER BY` comparison of two spilled rows, ties included (`Equal` for equal keys).
pub(crate) type RowOrder<R> = Box<dyn Fn(&R, &R) -> CmpOrdering + Send>;

/// One sorted run: a byte range of the spill file.
#[derive(Clone, Copy, Debug)]
struct Run {
    offset: u64,
    bytes: u64,
}

/// Sequential reader of one run through its own buffer. The file handle is shared, so every
/// refill seeks first; all readers and the writer of a merge live on one thread.
pub(crate) struct RunReader {
    file: Arc<File>,
    position: u64,
    end: u64,
    buffer: Vec<u8>,
    at: usize,
    filled: usize,
}

impl RunReader {
    fn new(file: Arc<File>, run: Run, buffer_bytes: usize) -> Self {
        Self {
            file,
            position: run.offset,
            end: run.offset + run.bytes,
            buffer: vec![0; buffer_bytes.max(1)],
            at: 0,
            filled: 0,
        }
    }

    fn remaining(&self) -> u64 {
        (self.end - self.position) + (self.filled - self.at) as u64
    }

    fn refill(&mut self) -> io::Result<()> {
        if self.position == self.end {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        let want = (self.end - self.position).min(self.buffer.len() as u64) as usize;
        let mut file = &*self.file;
        file.seek(SeekFrom::Start(self.position))?;
        file.read_exact(&mut self.buffer[..want])?;
        self.position += want as u64;
        self.at = 0;
        self.filled = want;
        Ok(())
    }

    fn byte(&mut self) -> io::Result<u8> {
        if self.at == self.filled {
            self.refill()?;
        }
        let byte = self.buffer[self.at];
        self.at += 1;
        Ok(byte)
    }

    fn fill(&mut self, mut out: &mut [u8]) -> io::Result<()> {
        while !out.is_empty() {
            if self.at == self.filled {
                self.refill()?;
            }
            let count = out.len().min(self.filled - self.at);
            out[..count].copy_from_slice(&self.buffer[self.at..self.at + count]);
            self.at += count;
            out = &mut out[count..];
        }
        Ok(())
    }

    fn fixed<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        let mut bytes = [0; N];
        self.fill(&mut bytes)?;
        Ok(bytes)
    }

    /// A length or count; never more than the bytes left in the run, so a damaged file cannot
    /// ask for an absurd allocation.
    fn len(&mut self) -> io::Result<usize> {
        let mut len = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = self.byte()?;
            len |= u64::from(byte & 0x7F) << shift;
            if byte & 0x80 == 0 {
                return if len <= self.remaining() {
                    Ok(len as usize)
                } else {
                    Err(corrupt("length"))
                };
            }
        }
        Err(corrupt("length"))
    }

    fn string(&mut self) -> io::Result<String> {
        let len = self.len()?;
        let mut bytes = vec![0; len];
        self.fill(&mut bytes)?;
        String::from_utf8(bytes).map_err(|_| corrupt("text"))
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

/// A row that can be written to a run and read back unchanged.
pub(crate) trait SpillRow: Sized {
    fn encode(&self, out: &mut Vec<u8>);
    fn decode(reader: &mut RunReader) -> io::Result<Self>;
}

/// A batch row: the values of the output columns, in schema order.
impl SpillRow for Vec<Value> {
    fn encode(&self, out: &mut Vec<u8>) {
        put_len(out, self.len());
        for value in self {
            encode_value(value, out);
        }
    }

    fn decode(reader: &mut RunReader) -> io::Result<Self> {
        let count = reader.len()?;
        let mut values = Vec::with_capacity(count);
        for _ in 0..count {
            values.push(reader.value()?);
        }
        Ok(values)
    }
}

/// A row-pipeline record: its fields in order.
impl SpillRow for Record {
    fn encode(&self, out: &mut Vec<u8>) {
        let fields = self.to_variables();
        put_len(out, fields.len());
        for (name, value) in fields.iter() {
            put_bytes(out, name.as_bytes());
            encode_value(value, out);
        }
    }

    fn decode(reader: &mut RunReader) -> io::Result<Self> {
        let count = reader.len()?;
        let mut fields = LinkedHashMap::with_capacity(count);
        for _ in 0..count {
            let name = reader.string()?;
            fields.insert(name, reader.value()?);
        }
        Ok(Record::new_with_variables(fields))
    }
}

/// Test hook: `LOGQ_SORT_RUN_ROWS=n` makes every full sort spill a run each `n` rows whatever
/// the budget, and `LOGQ_SORT_FAN_IN=k` caps the runs one merge reads, so tests reach the merge
/// and its extra passes on small inputs. Not a tuning interface.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SpillHook {
    pub(crate) run_rows: Option<usize>,
    pub(crate) fan_in: Option<usize>,
}

impl SpillHook {
    pub(crate) fn from_env() -> Self {
        let read = |name: &str| std::env::var(name).ok().and_then(|value| value.parse::<usize>().ok());
        Self {
            run_rows: read("LOGQ_SORT_RUN_ROWS").filter(|&rows| rows > 0),
            fan_in: read("LOGQ_SORT_FAN_IN").filter(|&fan_in| fan_in >= 2),
        }
    }
}

/// The spill file and the sorted runs written to it so far, in input order.
pub(crate) struct SpilledRuns {
    file: Arc<File>,
    len: u64,
    runs: Vec<Run>,
    fan_in_limit: Option<usize>,
}

impl SpilledRuns {
    pub(crate) fn create(hook: SpillHook) -> StreamResult<Self> {
        Ok(Self {
            file: Arc::new(tempfile::tempfile().map_err(io_error)?),
            len: 0,
            runs: Vec::new(),
            fan_in_limit: hook.fan_in,
        })
    }

    #[cfg(test)]
    pub(crate) fn run_count(&self) -> usize {
        self.runs.len()
    }

    /// Starts the next run; rows must be written in sorted order.
    pub(crate) fn begin_run(&mut self) -> RunWriter<'_> {
        RunWriter {
            start: self.len,
            runs: self,
            buffer: Vec::new(),
            flush_bytes: DEFAULT_BUFFER_BYTES,
        }
    }

    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        let mut file = &*self.file;
        file.seek(SeekFrom::Start(self.len))?;
        file.write_all(bytes)?;
        self.len += bytes.len() as u64;
        Ok(())
    }

    /// Merges all runs. Read buffers are charged to the query budget; `MemoryBudgetExceeded`
    /// means the budget cannot hold even a two-way merge.
    pub(crate) fn into_merge<R: SpillRow>(
        mut self,
        tracker: &MemoryTracker,
        compare: RowOrder<R>,
    ) -> StreamResult<RunMerge<R>> {
        let (mut fan_in, buffer_bytes) = plan_merge(tracker.available(), self.runs.len());
        if let Some(limit) = self.fan_in_limit {
            fan_in = fan_in.min(limit);
        }
        let mut memory = MemoryReservation::new(tracker.clone());
        // Every run read at once has a buffer, and a pass also fills one for the merged run.
        memory.add((fan_in + 1).saturating_mul(buffer_bytes))?;

        // More runs than one merge may read: merge consecutive groups into longer runs, keeping
        // group order, until one merge can read them all (`kWayMerge_passes`).
        while self.runs.len() > fan_in {
            let runs = std::mem::take(&mut self.runs);
            for group in runs.chunks(fan_in) {
                if let [run] = group {
                    self.runs.push(*run);
                    continue;
                }
                let mut merger = Merger::<R>::open(&self.file, group, buffer_bytes, &*compare).map_err(io_error)?;
                let mut writer = self.begin_run();
                writer.flush_bytes = buffer_bytes;
                while let Some(row) = merger.next(&*compare).map_err(io_error)? {
                    row.encode(writer.row());
                    writer.end_row()?;
                }
                writer.finish()?;
            }
        }
        memory.resize(self.runs.len().saturating_mul(buffer_bytes))?;
        let merger = Merger::open(&self.file, &self.runs, buffer_bytes, &*compare).map_err(io_error)?;
        Ok(RunMerge {
            merger,
            compare,
            _memory: memory,
        })
    }
}

/// How many runs one merge reads and each run's buffer size, within half of what the budget
/// still has: the other half is left to the decoded head rows and the batch being built.
fn plan_merge(available: Option<usize>, runs: usize) -> (usize, usize) {
    let Some(available) = available else {
        return (runs.clamp(2, MAX_FAN_IN), DEFAULT_BUFFER_BYTES);
    };
    let budget = available / 2;
    let affordable = (budget / MIN_BUFFER_BYTES).saturating_sub(1);
    let fan_in = runs.min(MAX_FAN_IN).min(affordable).max(2);
    let buffer_bytes = (budget / (fan_in + 1)).clamp(MIN_BUFFER_BYTES, MAX_BUFFER_BYTES);
    (fan_in, buffer_bytes)
}

/// Appends one run. Encode each row into [`RunWriter::row`], then call [`RunWriter::end_row`].
pub(crate) struct RunWriter<'a> {
    runs: &'a mut SpilledRuns,
    start: u64,
    buffer: Vec<u8>,
    flush_bytes: usize,
}

impl RunWriter<'_> {
    pub(crate) fn row(&mut self) -> &mut Vec<u8> {
        &mut self.buffer
    }

    pub(crate) fn end_row(&mut self) -> StreamResult<()> {
        if self.buffer.len() >= self.flush_bytes {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> StreamResult<()> {
        self.runs.append(&self.buffer).map_err(io_error)?;
        self.buffer.clear();
        Ok(())
    }

    /// Records the run. A writer dropped before this leaves bytes no run refers to.
    pub(crate) fn finish(mut self) -> StreamResult<()> {
        self.flush()?;
        let bytes = self.runs.len - self.start;
        if bytes > 0 {
            self.runs.runs.push(Run {
                offset: self.start,
                bytes,
            });
        }
        Ok(())
    }
}

/// The k-way merge of runs: a binary min-heap of run indices ordered by `(head row, run index)`.
struct Merger<R> {
    readers: Vec<RunReader>,
    heads: Vec<Option<R>>,
    heap: Vec<usize>,
}

impl<R: SpillRow> Merger<R> {
    fn open(
        file: &Arc<File>,
        runs: &[Run],
        buffer_bytes: usize,
        compare: &dyn Fn(&R, &R) -> CmpOrdering,
    ) -> io::Result<Self> {
        let mut merger = Self {
            readers: runs
                .iter()
                .map(|&run| RunReader::new(file.clone(), run, buffer_bytes))
                .collect(),
            heads: Vec::with_capacity(runs.len()),
            heap: Vec::with_capacity(runs.len()),
        };
        for index in 0..runs.len() {
            let head = merger.read(index)?;
            merger.heads.push(head);
            if merger.heads[index].is_some() {
                merger.heap.push(index);
                merger.sift_up(merger.heap.len() - 1, compare);
            }
        }
        Ok(merger)
    }

    fn read(&mut self, index: usize) -> io::Result<Option<R>> {
        let reader = &mut self.readers[index];
        if reader.remaining() == 0 {
            return Ok(None);
        }
        R::decode(reader).map(Some)
    }

    /// Whether run `left`'s head goes before run `right`'s: by the rows, then by run index, so
    /// equal rows leave in input order.
    fn before(&self, left: usize, right: usize, compare: &dyn Fn(&R, &R) -> CmpOrdering) -> bool {
        let rows = compare(
            self.heads[left].as_ref().expect("a run in the heap has a head"),
            self.heads[right].as_ref().expect("a run in the heap has a head"),
        );
        rows.then(left.cmp(&right)).is_lt()
    }

    fn sift_up(&mut self, mut at: usize, compare: &dyn Fn(&R, &R) -> CmpOrdering) {
        while at > 0 {
            let parent = (at - 1) / 2;
            if !self.before(self.heap[at], self.heap[parent], compare) {
                break;
            }
            self.heap.swap(at, parent);
            at = parent;
        }
    }

    fn sift_down(&mut self, mut at: usize, compare: &dyn Fn(&R, &R) -> CmpOrdering) {
        loop {
            let left = 2 * at + 1;
            if left >= self.heap.len() {
                break;
            }
            let right = left + 1;
            let mut least = left;
            if right < self.heap.len() && self.before(self.heap[right], self.heap[left], compare) {
                least = right;
            }
            if !self.before(self.heap[least], self.heap[at], compare) {
                break;
            }
            self.heap.swap(at, least);
            at = least;
        }
    }

    fn next(&mut self, compare: &dyn Fn(&R, &R) -> CmpOrdering) -> io::Result<Option<R>> {
        let Some(&index) = self.heap.first() else {
            return Ok(None);
        };
        let row = self.heads[index].take();
        self.heads[index] = self.read(index)?;
        if self.heads[index].is_none() {
            let last = self.heap.pop().expect("the heap is not empty");
            if self.heap.is_empty() {
                return Ok(row);
            }
            self.heap[0] = last;
        }
        self.sift_down(0, compare);
        Ok(row)
    }
}

/// The merged output of all runs: rows in stable sorted order.
pub(crate) struct RunMerge<R> {
    merger: Merger<R>,
    compare: RowOrder<R>,
    _memory: MemoryReservation,
}

impl<R: SpillRow> RunMerge<R> {
    pub(crate) fn next(&mut self) -> StreamResult<Option<R>> {
        self.merger.next(&*self.compare).map_err(io_error)
    }
}

/// The row pipeline's full `ORDER BY`: the stable sort of `source`. Records are sorted in memory
/// while their estimate fits the budget; past it they are spilled as sorted runs and merged.
pub(crate) fn sort_records(
    mut source: Box<dyn RecordStream>,
    keys: &[PathExpr],
    orderings: &[Ordering],
    memory: &MemoryTracker,
) -> StreamResult<Box<dyn RecordStream>> {
    let hook = SpillHook::from_env();
    let encoder = PrefixSortEncoder::default();
    let mut records = Vec::new();
    let mut retained = MemoryReservation::new(memory.clone());
    let mut runs: Option<SpilledRuns> = None;
    let spill = |records: Vec<Record>, runs: &mut Option<SpilledRuns>| -> StreamResult<()> {
        if records.is_empty() {
            return Ok(());
        }
        let runs = match runs {
            Some(runs) => runs,
            None => runs.insert(SpilledRuns::create(hook)?),
        };
        let mut writer = runs.begin_run();
        for record in encoder.sort(records, keys, orderings) {
            record.encode(writer.row());
            writer.end_row()?;
        }
        writer.finish()
    };
    while let Some(record) = source.next()? {
        let bytes = estimate_record(&record);
        records.push(record);
        let over_budget = match retained.add(bytes) {
            Ok(()) => false,
            Err(StreamError::MemoryBudgetExceeded) => true,
            Err(error) => return Err(error),
        };
        if over_budget || hook.run_rows.is_some_and(|rows| records.len() >= rows) {
            spill(std::mem::take(&mut records), &mut runs)?;
            retained.resize(0)?;
        }
    }
    if runs.is_none() {
        return Ok(Box::new(SortedRecords {
            records: encoder.sort(records, keys, orderings),
            _memory: retained,
        }));
    }
    spill(records, &mut runs)?;
    retained.resize(0)?;
    let keys = keys.to_vec();
    let orderings = orderings.to_vec();
    let merge = runs.expect("runs were spilled").into_merge(
        memory,
        Box::new(move |left: &Record, right: &Record| compare_records(left, right, &keys, &orderings)),
    )?;
    Ok(Box::new(MergedRecords { merge }))
}

/// Sorted records held in memory, charged to the budget until the stream is dropped.
struct SortedRecords {
    records: VecDeque<Record>,
    _memory: MemoryReservation,
}

impl RecordStream for SortedRecords {
    fn next(&mut self) -> StreamResult<Option<Record>> {
        Ok(self.records.pop_front())
    }

    fn close(&self) {}
}

struct MergedRecords {
    merge: RunMerge<Record>,
}

impl RecordStream for MergedRecords {
    fn next(&mut self) -> StreamResult<Option<Record>> {
        self.merge.next()
    }

    fn close(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::prefix_sort::compare_values;

    fn sample_values() -> Vec<Value> {
        let mut object = LinkedHashMap::new();
        object.insert("z".to_string(), Value::Int(1));
        object.insert("a".to_string(), Value::Array(vec![Value::Null, Value::Missing]));
        object.insert("".to_string(), Value::Object(Box::default()));
        let offset = chrono::FixedOffset::east_opt(-8 * 3600 - 30).unwrap();
        vec![
            Value::Missing,
            Value::Null,
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Int(0),
            Value::Int(i64::MIN),
            Value::Int(i64::MAX),
            Value::Float(OrderedFloat(0.0)),
            Value::Float(OrderedFloat(-0.0)),
            Value::Float(OrderedFloat(1.5)),
            Value::Float(OrderedFloat(f64::INFINITY)),
            Value::Float(OrderedFloat(f64::from_bits(0x7FF8_0000_0000_1234))),
            Value::Float(OrderedFloat(f64::from_bits(0xFFF0_0000_0000_0001))),
            Value::String("".into()),
            Value::String("a\u{0}b\n雪".into()),
            Value::String("x".repeat(70_000).into()),
            Value::DateTime(
                chrono::DateTime::from_timestamp(-1, 999_999_999)
                    .unwrap()
                    .with_timezone(&offset),
            ),
            // A leap second: 23:59:60 is stored as a nanosecond count past one second.
            Value::DateTime(
                chrono::DateTime::from_timestamp(1_483_228_799, 1_500_000_000)
                    .unwrap()
                    .fixed_offset(),
            ),
            Value::Host(Box::new(Host {
                hostname: "example.com".into(),
                port: 65_535,
            })),
            Value::HttpRequest(Box::new(HttpRequest {
                http_method: "PATCH",
                url_raw: "https://example.com/a b?c=雪".into(),
                http_version: "HTTP/2.0",
            })),
            Value::Object(Box::new(object)),
            Value::Array(vec![Value::Array(vec![]), Value::Float(OrderedFloat(-0.0))]),
        ]
    }

    /// Structural equality that tells apart what `Value`'s own equality ties: float bits
    /// (`-0.0`/`0.0`, NaN payloads), Int against Float, timestamps with different offsets.
    fn identical(left: &Value, right: &Value) -> bool {
        match (left, right) {
            (Value::Float(left), Value::Float(right)) => left.to_bits() == right.to_bits(),
            (Value::Int(left), Value::Int(right)) => left == right,
            (Value::DateTime(left), Value::DateTime(right)) => {
                left == right
                    && left.offset() == right.offset()
                    && left.timestamp_subsec_nanos() == right.timestamp_subsec_nanos()
            }
            (Value::Object(left), Value::Object(right)) => {
                left.len() == right.len()
                    && left
                        .iter()
                        .zip(right.iter())
                        .all(|((left_name, left), (right_name, right))| {
                            left_name == right_name && identical(left, right)
                        })
            }
            (Value::Array(left), Value::Array(right)) => {
                left.len() == right.len() && left.iter().zip(right).all(|(left, right)| identical(left, right))
            }
            (Value::Null, Value::Null) | (Value::Missing, Value::Missing) => true,
            (Value::Boolean(left), Value::Boolean(right)) => left == right,
            (Value::String(left), Value::String(right)) => left == right,
            (Value::Host(left), Value::Host(right)) => left == right,
            (Value::HttpRequest(left), Value::HttpRequest(right)) => left == right,
            _ => false,
        }
    }

    // The merge compares whole spill rows, and a batch spill row is a `Vec<Value>`.
    #[allow(clippy::ptr_arg)]
    fn by_first_column(left: &Vec<Value>, right: &Vec<Value>) -> CmpOrdering {
        compare_values(&left[0], &right[0])
    }

    fn write_run(runs: &mut SpilledRuns, rows: &[Vec<Value>]) {
        let mut writer = runs.begin_run();
        for row in rows {
            row.encode(writer.row());
            writer.end_row().unwrap();
        }
        writer.finish().unwrap();
    }

    fn drain<R: SpillRow>(mut merge: RunMerge<R>) -> Vec<R> {
        let mut rows = Vec::new();
        while let Some(row) = merge.next().unwrap() {
            rows.push(row);
        }
        rows
    }

    #[test]
    fn every_value_survives_a_run_unchanged_through_small_read_buffers() {
        let values = sample_values();
        for buffer_bytes in [1, 7, 4096] {
            let mut runs = SpilledRuns::create(SpillHook::default()).unwrap();
            write_run(&mut runs, &[values.clone(), vec![], values.clone()]);
            let mut reader = RunReader::new(runs.file.clone(), runs.runs[0], buffer_bytes);
            for expected in [&values[..], &[], &values[..]] {
                let row = Vec::<Value>::decode(&mut reader).unwrap();
                assert_eq!(row.len(), expected.len());
                for (actual, expected) in row.iter().zip(expected) {
                    assert!(identical(actual, expected), "{actual:?} != {expected:?}");
                }
            }
            assert_eq!(reader.remaining(), 0);
        }
    }

    #[test]
    fn records_keep_field_order_and_duplicate_free_names() {
        let mut fields = LinkedHashMap::new();
        fields.insert("b".to_string(), Value::Int(1));
        fields.insert("a".to_string(), Value::Missing);
        fields.insert("雪".to_string(), Value::String("x".into()));
        let record = Record::new_with_variables(fields);
        let mut runs = SpilledRuns::create(SpillHook::default()).unwrap();
        let mut writer = runs.begin_run();
        record.encode(writer.row());
        writer.end_row().unwrap();
        writer.finish().unwrap();
        let mut reader = RunReader::new(runs.file.clone(), runs.runs[0], 3);
        let decoded = Record::decode(&mut reader).unwrap();
        let names: Vec<_> = decoded.to_variables().keys().cloned().collect();
        assert_eq!(names, ["b", "a", "雪"]);
        assert!(
            decoded
                .to_variables()
                .values()
                .zip(record.to_variables().values())
                .all(|(left, right)| identical(left, right))
        );
    }

    /// Runs are consecutive input segments, each stably sorted; the merge is the stable sort
    /// of the whole input for every fan-in, including the passes a small fan-in forces.
    #[test]
    fn merging_runs_is_the_stable_sort_for_every_fan_in() {
        let mut state = 99u64;
        let mut next = move |below: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) % below
        };
        for round in 0..40 {
            let run_count = 1 + next(9) as usize;
            let mut input: Vec<Vec<Value>> = Vec::new();
            let mut chunks = Vec::new();
            for _ in 0..run_count {
                let len = next(12) as usize;
                let chunk: Vec<Vec<Value>> = (0..len)
                    .map(|_| {
                        let key = match next(6) {
                            0 => Value::Null,
                            1 => Value::Missing,
                            2 => Value::Float(OrderedFloat(next(3) as f64)),
                            _ => Value::Int(next(3) as i64),
                        };
                        vec![key, Value::Int(input.len() as i64 + chunks.len() as i64 * 1000)]
                    })
                    .collect();
                // The second column is the arrival ordinal, unique across the input.
                let chunk: Vec<Vec<Value>> = chunk
                    .into_iter()
                    .enumerate()
                    .map(|(index, mut row)| {
                        row[1] = Value::Int((input.len() + index) as i64);
                        row
                    })
                    .collect();
                input.extend(chunk.iter().cloned());
                chunks.push(chunk);
            }
            let mut expected = input.clone();
            expected.sort_by(by_first_column);

            for fan_in in [None, Some(2), Some(3)] {
                let mut runs = SpilledRuns::create(SpillHook { run_rows: None, fan_in }).unwrap();
                for chunk in &chunks {
                    let mut sorted = chunk.clone();
                    sorted.sort_by(by_first_column);
                    write_run(&mut runs, &sorted);
                }
                assert!(runs.run_count() <= run_count);
                let merged = drain(
                    runs.into_merge::<Vec<Value>>(&MemoryTracker::new(None), Box::new(by_first_column))
                        .unwrap(),
                );
                assert_eq!(merged.len(), expected.len(), "round {round}, fan-in {fan_in:?}");
                for (actual, expected) in merged.iter().zip(&expected) {
                    assert!(
                        identical(&actual[0], &expected[0]) && identical(&actual[1], &expected[1]),
                        "round {round}, fan-in {fan_in:?}: {actual:?} != {expected:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn merge_buffers_are_charged_and_a_budget_too_small_to_merge_fails() {
        let rows: Vec<Vec<Value>> = (0..50).map(|index| vec![Value::Int(index % 5)]).collect();
        let fill = |runs: &mut SpilledRuns| {
            for chunk in rows.chunks(10) {
                let mut sorted = chunk.to_vec();
                sorted.sort_by(by_first_column);
                write_run(runs, &sorted);
            }
        };

        // Room for two read buffers and the pass's write buffer only: fan-in 2, extra passes.
        let tracker = MemoryTracker::new(Some(8 * MIN_BUFFER_BYTES));
        let mut runs = SpilledRuns::create(SpillHook::default()).unwrap();
        fill(&mut runs);
        let merge = runs
            .into_merge::<Vec<Value>>(&tracker, Box::new(by_first_column))
            .unwrap();
        assert!(tracker.used() >= MIN_BUFFER_BYTES && tracker.used() <= 4 * MIN_BUFFER_BYTES);
        let merged = drain(merge);
        let mut expected = rows.clone();
        expected.sort_by(by_first_column);
        assert_eq!(merged, expected);
        assert_eq!(tracker.used(), 0, "the buffers are released with the merge");

        let tracker = MemoryTracker::new(Some(MIN_BUFFER_BYTES));
        let mut runs = SpilledRuns::create(SpillHook::default()).unwrap();
        fill(&mut runs);
        assert!(matches!(
            runs.into_merge::<Vec<Value>>(&tracker, Box::new(by_first_column)),
            Err(StreamError::MemoryBudgetExceeded)
        ));
        assert_eq!(tracker.used(), 0);
    }

    #[test]
    fn damaged_runs_are_reported_not_trusted() {
        let mut runs = SpilledRuns::create(SpillHook::default()).unwrap();
        // One column announced, then a tag no value has.
        runs.append(&[1, 200]).unwrap();
        // A string longer than the run.
        runs.append(&[1, TAG_STRING, 0xFF, 0xFF, 0x03]).unwrap();
        let file = runs.file.clone();
        for run in [Run { offset: 0, bytes: 2 }, Run { offset: 2, bytes: 5 }] {
            let mut reader = RunReader::new(file.clone(), run, 16);
            let error = Vec::<Value>::decode(&mut reader).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        }
        // A run cut short.
        let mut reader = RunReader::new(file, Run { offset: 2, bytes: 2 }, 16);
        assert!(Vec::<Value>::decode(&mut reader).is_err());
    }
}
