//! External merge sort for `ORDER BY` (and sequence-order restoration for spilled `GROUP BY`,
//! `DISTINCT`, `HashJoin`, and `SetOp` operators) under `--max-memory`.
//!
//! When retained rows outgrow the budget, they are sorted and written as one LZ4-compressed
//! *run* ([`SpillSegment`]) into an anonymous temporary file, and collection continues with an
//! empty store. Runs are consecutive segments of the input in arrival order, each in stable
//! sorted order. The output is their k-way merge: the smallest head row wins, the lowest run
//! index on ties — which is the stable sort of the whole input (`kWayMerge_eq_stableSort` in
//! `lean/Logq/Sort.lean`; the heap picks that row, `kWayMerge_heap_unique`). With more runs than
//! the merge may read at once, consecutive groups are merged into a fresh temporary file per
//! pass (`kWayMerge_passes`), dropping the previous pass's file handles so temporary disk space
//! is reclaimed immediately between passes.

use crate::common::types::Value;
use crate::execution::memory::{MemoryReservation, MemoryTracker, estimate_record};
use crate::execution::prefix_sort::{PrefixSortEncoder, compare_records};
use crate::execution::probe::Place;
use crate::execution::spill::{SpillBlockReader, SpillFile, SpillSegment, put_bytes};
pub(crate) use crate::execution::spill::{encode_value, put_len, put_string};
use crate::execution::stream::{Record, RecordStream};
use crate::execution::types::{Ordering, StreamError, StreamResult};
use crate::syntax::ast::PathExpr;
use linked_hash_map::LinkedHashMap;
use std::cmp::Ordering as CmpOrdering;
use std::collections::VecDeque;
use std::io;

/// The smallest read/frame buffer a run may get; below it the budget cannot hold a merge.
const MIN_BUFFER_BYTES: usize = crate::execution::spill::MIN_MERGE_BUFFER_BYTES;
const MAX_BUFFER_BYTES: usize = 1024 * 1024;
/// Frame buffer per run when no budget limits the merge (e.g. test hooks).
const DEFAULT_BUFFER_BYTES: usize = 64 * 1024;
/// Most runs read by one merge.
const MAX_FAN_IN: usize = 128;

fn io_error(error: io::Error) -> StreamError {
    StreamError::General(format!("temporary sort file: {error}"))
}

/// Sequential reader over one LZ4-compressed run segment.
pub(crate) type RunReader = SpillBlockReader;

/// The `ORDER BY` comparison of two spilled rows, ties included (`Equal` for equal keys).
pub(crate) type RowOrder<R> = Box<dyn Fn(&R, &R) -> CmpOrdering + Send>;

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

/// Sequence-tagged scalar value used by ungrouped external `SUM(DISTINCT)` / `AVG(DISTINCT)`
/// and `PERCENTILE_DISC` spill merges.
impl SpillRow for (u64, Value) {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.0.to_le_bytes());
        encode_value(&self.1, out);
    }

    fn decode(reader: &mut RunReader) -> io::Result<Self> {
        let seq = u64::from_le_bytes(reader.fixed()?);
        let val = reader.value()?;
        Ok((seq, val))
    }
}

/// Sequence-tagged batch row used to restore first-occurrence arrival order after partitioned
/// hash spill in `GROUP BY`, `DISTINCT`, and `INTERSECT`/`EXCEPT`.
impl SpillRow for (u64, Vec<Value>) {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.0.to_le_bytes());
        self.1.encode(out);
    }

    fn decode(reader: &mut RunReader) -> io::Result<Self> {
        let seq = u64::from_le_bytes(reader.fixed()?);
        let row = Vec::<Value>::decode(reader)?;
        Ok((seq, row))
    }
}

/// Probe-sequence + build-match-ordinal tagged row used to restore exact `HashJoin` output order
/// across Grace Hash Join partitions.
impl SpillRow for (u64, u32, Vec<Value>) {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.0.to_le_bytes());
        out.extend_from_slice(&self.1.to_le_bytes());
        self.2.encode(out);
    }

    fn decode(reader: &mut RunReader) -> io::Result<Self> {
        let left_seq = u64::from_le_bytes(reader.fixed()?);
        let match_idx = u32::from_le_bytes(reader.fixed()?);
        let row = Vec::<Value>::decode(reader)?;
        Ok((left_seq, match_idx, row))
    }
}

/// A row-pipeline record: its fields in order, plus optional table-alias `scopes`,
/// out-of-band `slot_group` identity, and out-of-band `hidden` sort keys.
impl SpillRow for Record {
    fn encode(&self, out: &mut Vec<u8>) {
        let fields = self.to_variables();
        put_len(out, fields.len());
        for (name, value) in fields.iter() {
            put_bytes(out, name.as_bytes());
            encode_value(value, out);
        }
        let flags = u8::from(self.scopes().is_some())
            | (u8::from(self.slot_group().is_some()) << 1)
            | (u8::from(self.hidden().is_some()) << 2)
            | (u8::from(self.scopes().is_some() && !self.allows_bare_scopes()) << 3);
        out.push(flags);
        if let Some(scopes) = self.scopes() {
            put_len(out, scopes.len());
            for (name, value) in scopes.iter() {
                put_bytes(out, name.as_bytes());
                encode_value(value, out);
            }
        }
        if let Some(group) = self.slot_group() {
            out.extend_from_slice(&group.get().to_le_bytes());
        }
        if let Some(hidden) = self.hidden() {
            put_len(out, hidden.len());
            for (name, value) in hidden.iter() {
                put_bytes(out, name.as_bytes());
                encode_value(value, out);
            }
        }
    }

    fn decode(reader: &mut RunReader) -> io::Result<Self> {
        let count = reader.len()?;
        let mut fields = LinkedHashMap::with_capacity(count);
        for _ in 0..count {
            let name = reader.string()?;
            fields.insert(name, reader.value()?);
        }
        let flags = reader.byte()?;
        if flags > 15 {
            return Err(crate::execution::spill::corrupt("Record metadata tag"));
        }
        let scopes = if (flags & 1) != 0 {
            let sc_count = reader.len()?;
            let mut sc = LinkedHashMap::with_capacity(sc_count);
            for _ in 0..sc_count {
                let name = reader.string()?;
                sc.insert(name, reader.value()?);
            }
            Some(Box::new(sc))
        } else {
            None
        };
        let slot_group = if (flags & 2) != 0 {
            let raw = u32::from_le_bytes(reader.fixed()?);
            let gid = crate::common::types::SlotGroupId::new(raw)
                .ok_or_else(|| crate::execution::spill::corrupt("Record slot_group zero"))?;
            Some(gid)
        } else {
            None
        };
        let hidden = if (flags & 4) != 0 {
            let hid_count = reader.len()?;
            let mut hid = LinkedHashMap::with_capacity(hid_count);
            for _ in 0..hid_count {
                let name = reader.string()?;
                hid.insert(name, reader.value()?);
            }
            Some(Box::new(hid))
        } else {
            None
        };
        Ok(Record::new_with_variables_and_scopes(fields, scopes)
            .with_bare_scopes((flags & 8) == 0)
            .with_slot_group(slot_group)
            .with_hidden(hidden))
    }
}

/// Sequence-tagged row-pipeline record used by spilled `DistinctStream` to restore exact
/// first-occurrence arrival order across hash partitions.
impl SpillRow for (u64, Record) {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.0.to_le_bytes());
        self.1.encode(out);
    }

    fn decode(reader: &mut RunReader) -> io::Result<Self> {
        let seq = u64::from_le_bytes(reader.fixed()?);
        let record = Record::decode(reader)?;
        Ok((seq, record))
    }
}

/// Probe-sequence + build-match-ordinal tagged row-pipeline record used by spilled
/// `HashJoinStream` to restore exact join emission order across Grace partitions.
impl SpillRow for (u64, u32, Record) {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.0.to_le_bytes());
        out.extend_from_slice(&self.1.to_le_bytes());
        self.2.encode(out);
    }

    fn decode(reader: &mut RunReader) -> io::Result<Self> {
        let left_seq = u64::from_le_bytes(reader.fixed()?);
        let match_idx = u32::from_le_bytes(reader.fixed()?);
        let record = Record::decode(reader)?;
        Ok((left_seq, match_idx, record))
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

/// The active spill file (lazily opened on first [`Self::begin_run`]) and the LZ4-compressed
/// sorted runs written so far, in input order.
pub(crate) struct SpilledRuns {
    /// Of the query whose files these are.
    tracker: MemoryTracker,
    file: Option<SpillFile>,
    runs: Vec<SpillSegment>,
    fan_in_limit: Option<usize>,
}

impl SpilledRuns {
    pub(crate) fn create(memory: &MemoryTracker, hook: SpillHook) -> StreamResult<Self> {
        Ok(Self {
            tracker: memory.clone(),
            file: None,
            runs: Vec::new(),
            fan_in_limit: hook.fan_in,
        })
    }

    #[cfg(test)]
    pub(crate) fn run_count(&self) -> usize {
        self.runs.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }

    /// Appends a pre-built sorted [`SpillSegment`] as one run without copying.
    pub(crate) fn push_segment(&mut self, seg: SpillSegment) {
        self.runs.push(seg);
    }

    /// Consumes this run collection and returns its underlying segments for merging.
    pub(crate) fn into_segments(self) -> Vec<SpillSegment> {
        self.runs
    }

    /// Starts the next run using the default frame buffer size; rows must be written in sorted order.
    pub(crate) fn begin_run(&mut self) -> StreamResult<RunWriter<'_>> {
        self.begin_run_with_flush(DEFAULT_BUFFER_BYTES)
    }

    /// Starts the next run with an explicit frame flush threshold, multiplexing all runs into
    /// one shared temporary file so callers never hold one file descriptor per partition.
    pub(crate) fn begin_run_with_flush(&mut self, flush_bytes: usize) -> StreamResult<RunWriter<'_>> {
        let file = match self.file.as_mut() {
            Some(file) => file,
            None => self.file.insert(SpillFile::create(&self.tracker)?),
        };
        file.begin(Place::Run(self.runs.len()));
        let start = file.len();
        Ok(RunWriter {
            start,
            runs: self,
            buffer: Vec::new(),
            comp_scratch: Vec::new(),
            flush_bytes: flush_bytes.max(MIN_BUFFER_BYTES),
            finished: false,
        })
    }

    /// Merges all runs. Frame buffers are charged to the query budget; `MemoryBudgetExceeded`
    /// means the budget cannot hold even a two-way merge. Each intermediate merge pass writes
    /// into a fresh anonymous spill file and drops the previous pass's segments so temporary
    /// disk space is reclaimed immediately.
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

        tracker.probe().merge(self.runs.len(), fan_in);
        // More runs than one merge may read: merge consecutive groups into longer runs, keeping
        // group order, until one merge can read them all (`kWayMerge_passes`).
        while self.runs.len() > fan_in {
            let old_runs = std::mem::take(&mut self.runs);
            let mut next_file = SpillFile::create(tracker)?;
            let mut next_runs = Vec::with_capacity(old_runs.len().div_ceil(fan_in));
            let mut raw_buf = Vec::new();
            let mut comp_buf = Vec::new();
            for group in old_runs.chunks(fan_in) {
                next_file.begin(Place::Run(next_runs.len()));
                if let [seg] = group {
                    next_runs.push(next_file.copy_segment(seg).map_err(io_error)?);
                    continue;
                }
                let mut merger = Merger::<R>::open(group, &*compare).map_err(io_error)?;
                let start = next_file.len();
                raw_buf.clear();
                while let Some(row) = merger.next(&*compare).map_err(io_error)? {
                    row.encode(&mut raw_buf);
                    if raw_buf.len() >= buffer_bytes {
                        next_file.append_frame(&raw_buf, &mut comp_buf).map_err(io_error)?;
                        raw_buf.clear();
                    }
                }
                if !raw_buf.is_empty() {
                    next_file.append_frame(&raw_buf, &mut comp_buf).map_err(io_error)?;
                }
                if let Some(seg) = next_file.finish_segment(start) {
                    next_runs.push(seg);
                }
            }
            self.file = Some(next_file);
            self.runs = next_runs;
            tracker.probe().merge(self.runs.len(), fan_in);
            // `old_runs` drops here, releasing the previous pass's temp file back to the OS.
        }
        memory.resize(self.runs.len().saturating_mul(buffer_bytes))?;
        let merger = Merger::open(&self.runs, &*compare).map_err(io_error)?;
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
    comp_scratch: Vec<u8>,
    flush_bytes: usize,
    finished: bool,
}

impl Drop for RunWriter<'_> {
    fn drop(&mut self) {
        if !self.finished {
            if let Some(file) = self.runs.file.as_mut() {
                file.truncate(self.start);
            }
        }
    }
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
        if !self.buffer.is_empty() {
            self.runs
                .file
                .as_mut()
                .expect("begin_run initializes file")
                .append_frame(&self.buffer, &mut self.comp_scratch)
                .map_err(io_error)?;
            self.buffer.clear();
        }
        Ok(())
    }

    /// Records the run. Dropping the writer without calling `finish` truncates any flushed bytes
    /// written for this run back to `self.start`.
    pub(crate) fn finish(mut self) -> StreamResult<()> {
        self.flush()?;
        self.finished = true;
        if let Some(seg) = self
            .runs
            .file
            .as_ref()
            .expect("begin_run initializes file")
            .finish_segment(self.start)
        {
            self.runs.runs.push(seg);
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
    fn open(runs: &[SpillSegment], compare: &dyn Fn(&R, &R) -> CmpOrdering) -> io::Result<Self> {
        let mut merger = Self {
            readers: runs.iter().cloned().map(RunReader::open).collect(),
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
        if reader.is_exhausted() {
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
    threads: usize,
) -> StreamResult<Box<dyn RecordStream>> {
    let hook = SpillHook::from_env();
    let encoder = PrefixSortEncoder::default();
    let mut records = Vec::new();
    let mut retained = MemoryReservation::new(memory.clone());
    let mut runs: Option<SpilledRuns> = None;
    let sort_threads =
        crate::execution::memory::budgeted_workers(threads, memory, crate::execution::memory::STREAMING_WORKER_BUDGET);
    let mut largest_record = 0usize;
    let spill = |records: Vec<Record>, runs: &mut Option<SpilledRuns>| -> StreamResult<()> {
        if records.is_empty() {
            return Ok(());
        }
        let runs = match runs {
            Some(runs) => runs,
            None => runs.insert(SpilledRuns::create(memory, hook)?),
        };
        let mut writer = runs.begin_run()?;
        for record in encoder.sort(records, keys, orderings) {
            record.encode(writer.row());
            writer.end_row()?;
        }
        writer.finish()
    };
    while let Some(record) = source.next()? {
        let bytes = estimate_record(&record);
        largest_record = largest_record.max(bytes);
        records.push(record);
        let over_budget = match retained.add(bytes) {
            Ok(()) => {
                if let Some(limit) = memory.limit() {
                    // When the child stream is parallel (e.g. a batch scan or hash join under a
                    // row-only ORDER BY), keep enough headroom free for in-flight child batches
                    // and worker buffers so increasing `--max-memory` never starves them.
                    let batch_est = largest_record
                        .saturating_mul(crate::execution::batch::BATCH_SIZE)
                        .max(256 * 1024);
                    let headroom = if sort_threads > 1 {
                        let cap = if batch_est >= limit / 2 {
                            (limit / 4).saturating_mul(3)
                        } else {
                            limit / 2
                        };
                        cap.min(batch_est.saturating_mul(2 * sort_threads))
                    } else {
                        (limit / 2).min(batch_est)
                    };
                    let min_run = (headroom / 4).max(32 * 1024).min(limit / 4);
                    (retained.bytes() >= min_run && memory.available().is_some_and(|avail| avail < headroom))
                        || (sort_threads > 1 && retained.bytes() >= limit.saturating_sub(headroom).max(min_run))
                } else {
                    false
                }
            }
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

/// Bounded top-N (`ORDER BY ... LIMIT limit [OFFSET offset]`) over row-pipeline records,
/// spilling into external merge-sort runs under `--max-memory` (`>= MIN_HASH_SPILL_BUDGET`)
/// when the bounded heap outgrows the budget (e.g. `SELECT * ... ORDER BY <expr> LIMIT k`).
pub(crate) fn top_n_records(
    mut stream: Box<dyn RecordStream>,
    keys: &[PathExpr],
    orderings: &[Ordering],
    limit: usize,
    offset: usize,
    memory: &MemoryTracker,
    threads: usize,
) -> StreamResult<Box<dyn RecordStream>> {
    if limit == 0 {
        return Ok(Box::new(SortedRecords {
            records: VecDeque::new(),
            _memory: MemoryReservation::default(),
        }));
    }
    let Some(bound) = offset.checked_add(limit) else {
        let sorted = sort_records(stream, keys, orderings, memory, threads)?;
        let stream: Box<dyn RecordStream> = if offset > 0 {
            Box::new(crate::execution::stream::OffsetStream::new(offset as u64, sorted))
        } else {
            sorted
        };
        return Ok(Box::new(crate::execution::stream::LimitStream::new(
            limit as u64,
            stream,
        )));
    };
    let can_spill = memory
        .limit()
        .is_some_and(|b| b >= crate::execution::spill::MIN_HASH_SPILL_BUDGET);
    let mut top_n = crate::execution::prefix_sort::BoundedTopN::new_with_memory_tracker(
        bound,
        keys.to_vec(),
        orderings.to_vec(),
        memory.clone(),
    );
    let mut overflow_record: Option<Record> = None;
    while let Some(record) = stream.next()? {
        match top_n.try_push_or_return(record) {
            Ok(()) => {}
            Err((rec, StreamError::MemoryBudgetExceeded)) if can_spill => {
                overflow_record = Some(rec);
                break;
            }
            Err((_, err)) => return Err(err),
        }
    }
    let Some(first_overflow) = overflow_record else {
        let tracked = top_n.tracked_bytes();
        // `top_n.finish()` consumes `top_n` and releases its RAII reservation on drop.
        let mut rows = top_n.finish();
        let drop_count = offset.min(rows.len());
        rows.drain(..drop_count);
        let mut retained = MemoryReservation::new(memory.clone());
        let kept_bytes: usize = rows.iter().map(estimate_record).sum();
        retained.add(kept_bytes.min(tracked))?;
        return Ok(Box::new(SortedRecords {
            records: rows,
            _memory: retained,
        }));
    };

    // Spill the already-sorted `BoundedTopN` contents as run #0 (`finish()` releases its RAII
    // reservation on drop), then stream `first_overflow` + remaining rows through external merge.
    let held = top_n.finish();

    let hook = SpillHook::from_env();
    let mut runs = SpilledRuns::create(memory, hook)?;
    if !held.is_empty() {
        let mut writer = runs.begin_run()?;
        for record in held {
            record.encode(writer.row());
            writer.end_row()?;
        }
        writer.finish()?;
    }

    let encoder = PrefixSortEncoder::default();
    let sort_threads =
        crate::execution::memory::budgeted_workers(threads, memory, crate::execution::memory::STREAMING_WORKER_BUDGET);
    let mut records: Vec<Record> = Vec::new();
    let mut retained = MemoryReservation::new(memory.clone());
    let flush_run = |records: Vec<Record>, runs: &mut SpilledRuns| -> StreamResult<()> {
        if records.is_empty() {
            return Ok(());
        }
        let mut writer = runs.begin_run()?;
        for record in encoder.sort(records, keys, orderings) {
            record.encode(writer.row());
            writer.end_row()?;
        }
        writer.finish()
    };

    let mut pending = Some(first_overflow);
    loop {
        let record = match pending.take() {
            Some(rec) => rec,
            None => match stream.next()? {
                Some(rec) => rec,
                None => break,
            },
        };
        let bytes = estimate_record(&record);
        records.push(record);
        let over_budget = match retained.add(bytes) {
            Ok(()) => {
                if let Some(limit_bytes) = memory.limit() {
                    let headroom = (limit_bytes / 4).clamp(64 * 1024, 256 * 1024);
                    let min_run = (headroom / 4).max(32 * 1024).min(limit_bytes / 4);
                    (retained.bytes() >= min_run && memory.available().is_some_and(|avail| avail < headroom))
                        || (sort_threads > 1 && retained.bytes() >= limit_bytes.saturating_sub(headroom).max(min_run))
                } else {
                    false
                }
            }
            Err(StreamError::MemoryBudgetExceeded) => true,
            Err(err) => return Err(err),
        };
        if over_budget || hook.run_rows.is_some_and(|rows| records.len() >= rows) {
            flush_run(std::mem::take(&mut records), &mut runs)?;
            retained.resize(0)?;
        }
    }
    flush_run(records, &mut runs)?;
    retained.resize(0)?;

    let keys_owned = keys.to_vec();
    let orderings_owned = orderings.to_vec();
    let merge = runs.into_merge(
        memory,
        Box::new(move |left: &Record, right: &Record| compare_records(left, right, &keys_owned, &orderings_owned)),
    )?;
    let merged: Box<dyn RecordStream> = Box::new(MergedRecords { merge });
    let merged: Box<dyn RecordStream> = if offset > 0 {
        Box::new(crate::execution::stream::OffsetStream::new(offset as u64, merged))
    } else {
        merged
    };
    Ok(Box::new(crate::execution::stream::LimitStream::new(
        limit as u64,
        merged,
    )))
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
    use crate::common::types::{Host, HttpRequest, parse_nullable_http_request};
    use crate::execution::prefix_sort::compare_values;
    use ordered_float::OrderedFloat;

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
                http_method: "PATCH".into(),
                url_raw: "https://example.com/a b?c=雪".into(),
                http_version: "HTTP/2.0".into(),
            })),
            Value::HttpRequest(Box::new(parse_nullable_http_request("- http://e.com:80- ").unwrap())),
            Value::HttpRequest(Box::new(parse_nullable_http_request("").unwrap())),
            Value::Object(Box::new(object)),
            Value::Array(vec![Value::Array(vec![]), Value::Float(OrderedFloat(-0.0))]),
        ]
    }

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

    #[allow(clippy::ptr_arg)]
    fn by_first_column(left: &Vec<Value>, right: &Vec<Value>) -> CmpOrdering {
        compare_values(&left[0], &right[0])
    }

    fn write_run(runs: &mut SpilledRuns, rows: &[Vec<Value>]) {
        let mut writer = runs.begin_run().unwrap();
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
    fn every_value_survives_a_compressed_run_unchanged() {
        let values = sample_values();
        let mut runs = SpilledRuns::create(&MemoryTracker::default(), SpillHook::default()).unwrap();
        write_run(&mut runs, &[values.clone(), vec![], values.clone()]);
        let mut reader = RunReader::open(runs.runs[0].clone());
        for expected in [&values[..], &[], &values[..]] {
            let row = Vec::<Value>::decode(&mut reader).unwrap();
            assert_eq!(row.len(), expected.len());
            for (actual, expected) in row.iter().zip(expected) {
                assert!(identical(actual, expected), "{actual:?} != {expected:?}");
            }
        }
        assert!(reader.is_exhausted());
    }

    #[test]
    fn records_keep_field_order_and_duplicate_free_names() {
        let mut fields = LinkedHashMap::new();
        fields.insert("b".to_string(), Value::Int(1));
        fields.insert("a".to_string(), Value::Missing);
        fields.insert("雪".to_string(), Value::String("x".into()));
        let record = Record::new_with_variables(fields);
        let mut runs = SpilledRuns::create(&MemoryTracker::default(), SpillHook::default()).unwrap();
        let mut writer = runs.begin_run().unwrap();
        record.encode(writer.row());
        writer.end_row().unwrap();
        writer.finish().unwrap();
        let mut reader = RunReader::open(runs.runs[0].clone());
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
                let mut runs =
                    SpilledRuns::create(&MemoryTracker::default(), SpillHook { run_rows: None, fan_in }).unwrap();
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

        let tracker = MemoryTracker::new(Some(8 * MIN_BUFFER_BYTES));
        let mut runs = SpilledRuns::create(&MemoryTracker::default(), SpillHook::default()).unwrap();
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
        let mut runs = SpilledRuns::create(&MemoryTracker::default(), SpillHook::default()).unwrap();
        fill(&mut runs);
        assert!(matches!(
            runs.into_merge::<Vec<Value>>(&tracker, Box::new(by_first_column)),
            Err(StreamError::MemoryBudgetExceeded)
        ));
        assert_eq!(tracker.used(), 0);
    }

    #[test]
    fn multi_pass_merge_reclaims_previous_pass_spill_file() {
        let mut runs = SpilledRuns::create(
            &MemoryTracker::default(),
            SpillHook {
                run_rows: None,
                fan_in: Some(2),
            },
        )
        .unwrap();
        for i in 0..5 {
            write_run(&mut runs, &[vec![Value::Int(5 - i)]]);
        }
        let pass0_weak = std::sync::Arc::downgrade(&runs.file.as_ref().unwrap().file());
        let merge = runs
            .into_merge::<Vec<Value>>(&MemoryTracker::new(None), Box::new(by_first_column))
            .unwrap();
        // Every initial run was merged into newer pass files, so pass 0's file is already dropped.
        assert!(
            pass0_weak.upgrade().is_none(),
            "previous pass spill file should be dropped immediately after multi-pass merge"
        );
        let merged = drain(merge);
        let expected: Vec<Vec<Value>> = (1..=5).map(|i| vec![Value::Int(i)]).collect();
        assert_eq!(merged, expected);
    }

    #[test]
    fn damaged_runs_are_reported_not_trusted() {
        let mut file = SpillFile::create(&MemoryTracker::default()).unwrap();
        let mut scratch = Vec::new();
        let s0 = file.len();
        file.append_frame(&[1, 200], &mut scratch).unwrap();
        let seg0 = file.finish_segment(s0).unwrap();

        let s1 = file.len();
        file.append_frame(&[1, 6, 0xFF, 0xFF, 0x03], &mut scratch).unwrap();
        let seg1 = file.finish_segment(s1).unwrap();

        for seg in [seg0, seg1.clone()] {
            let mut reader = RunReader::open(seg);
            let error = Vec::<Value>::decode(&mut reader).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        }
        // Truncated frame header
        let truncated = SpillSegment::single(seg1.file, seg1.extents[0].offset, 4);
        let mut reader = RunReader::open(truncated);
        assert!(Vec::<Value>::decode(&mut reader).is_err());
    }
}
