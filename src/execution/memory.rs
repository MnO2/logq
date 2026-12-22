//! The query-wide `--max-memory` tracker and per-operator reservations. Estimates retained
//! execution state (keys, values, records, hash tables, candidate rows), not process RSS.

use crate::common::types::Value;
use crate::execution::probe::{QueryProbe, Wait};
use crate::execution::stream::Record;
use crate::execution::types::{StreamError, StreamResult};

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};

/// Per-worker memory floor for parallel streaming pipelines (reorder and lookahead buffers).
pub(crate) const STREAMING_WORKER_BUDGET: usize = 1024 * 1024;

/// Per-worker memory floor for parallel bounded top-N (`MorselTopNStream` holds no reorder buffer,
/// only one active batch and one bounded heap per worker).
pub(crate) const TOP_N_WORKER_BUDGET: usize = 256 * 1024;

/// Per-worker memory floor for parallel aggregation sinks (partial hash table + spill buffers).
pub(crate) const AGGREGATE_WORKER_BUDGET: usize = 512 * 1024;

/// Cap parallel worker count so per-worker working sets and reorder/spill buffers stay inside
/// `--max-memory` rather than failing only at higher `--threads`.
///
/// Without a budget, returns `requested.max(1)`. With a budget, allows at most
/// `budget / per_worker_bytes` workers (clamped to `1..=requested.max(1)`).
pub(crate) fn budgeted_workers(requested: usize, memory: &MemoryTracker, per_worker_bytes: usize) -> usize {
    let requested = requested.max(1);
    match memory.limit() {
        None => requested,
        Some(budget) => (budget / per_worker_bytes.max(1)).clamp(1, requested),
    }
}

#[derive(Debug)]
struct MemoryState {
    limit: usize,
    used: AtomicUsize,
    waiters: AtomicUsize,
    release_lock: Mutex<()>,
    release_cv: Condvar,
}

/// The memory of one query. Every operator and every thread of the query has a clone, so what
/// belongs to the query and not to one operator goes with it: [`Self::probe`] too.
#[derive(Clone, Debug, Default)]
pub(crate) struct MemoryTracker {
    state: Option<Arc<MemoryState>>,
    probe: QueryProbe,
}

impl MemoryTracker {
    pub(crate) fn new(limit: Option<usize>) -> Self {
        Self {
            state: limit.map(|limit| {
                Arc::new(MemoryState {
                    limit,
                    used: AtomicUsize::new(0),
                    waiters: AtomicUsize::new(0),
                    release_lock: Mutex::new(()),
                    release_cv: Condvar::new(),
                })
            }),
            ..Self::default()
        }
    }

    /// A tracker whose query is watched by `recorder`.
    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) fn watched(limit: usize, recorder: &Arc<crate::execution::probe::Recorder>) -> Self {
        Self {
            probe: QueryProbe::of(recorder),
            ..Self::new(Some(limit))
        }
    }

    /// Empty in a normal build.
    #[inline(always)]
    pub(crate) fn probe(&self) -> &QueryProbe {
        &self.probe
    }

    /// How many clones there are of a tracker that has a limit, this one included: those that
    /// operators and threads of the query hold. How many threads are in [`Self::wait_until`].
    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) fn holders_and_waiters(&self) -> (usize, usize) {
        self.state.as_ref().map_or((0, 0), |state| {
            (Arc::strong_count(state), state.waiters.load(Ordering::SeqCst))
        })
    }

    #[inline]
    pub(crate) fn limit(&self) -> Option<usize> {
        self.state.as_ref().map(|state| state.limit)
    }

    #[cfg(any(test, feature = "bench-internals"))]
    pub(crate) fn used(&self) -> usize {
        self.state
            .as_ref()
            .map_or(0, |state| state.used.load(Ordering::Relaxed))
    }

    /// Bytes the budget still has room for; `None` without a budget.
    #[inline]
    pub(crate) fn available(&self) -> Option<usize> {
        self.state
            .as_ref()
            .map(|state| state.limit.saturating_sub(state.used.load(Ordering::Relaxed)))
    }

    #[cfg(test)]
    #[track_caller]
    pub(crate) fn add(&self, bytes: usize) -> StreamResult<()> {
        match &self.state {
            Some(state) if bytes > 0 => self.grow(state, 0, bytes),
            _ => Ok(()),
        }
    }

    #[cfg_attr(any(test, feature = "bench-internals"), track_caller)]
    pub(crate) fn replace(&self, removed: usize, added: usize) -> StreamResult<()> {
        match &self.state {
            Some(state) if added > removed => self.grow(state, removed, added - removed),
            _ => {
                self.release(removed.saturating_sub(added));
                Ok(())
            }
        }
    }

    /// The one place where the total grows, for one that has charged `held` before. A refusal leaves
    /// it as it was.
    #[inline]
    #[cfg_attr(any(test, feature = "bench-internals"), track_caller)]
    fn grow(&self, state: &MemoryState, held: usize, bytes: usize) -> StreamResult<()> {
        let mut cur = state.used.load(Ordering::SeqCst);
        let charge = self.probe.charge(state.limit, cur, held, bytes);
        loop {
            let next = cur.saturating_add(bytes);
            if next > state.limit || charge.is_refused() {
                charge.end(cur, false);
                return Err(StreamError::MemoryBudgetExceeded);
            }
            match state
                .used
                .compare_exchange_weak(cur, next, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => {
                    charge.end(cur, true);
                    return Ok(());
                }
                Err(actual) => cur = actual,
            }
        }
    }

    #[inline]
    pub(crate) fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        if let Some(state) = &self.state {
            // Saturating release via CAS only if underflow would occur; in normal operation
            // `used >= bytes` always holds, so a single fetch_sub suffices.
            // `SeqCst` here, in `notify_waiters` and in `wait_until`: either this thread sees the
            // waiter, or the waiter sees what this thread released.
            let prev = state.used.fetch_sub(bytes, Ordering::SeqCst);
            if prev < bytes {
                state.used.store(0, Ordering::SeqCst);
                self.probe.released_too_much();
            }
            self.notify_waiters();
        }
    }

    /// Wake the threads in [`Self::wait_until`] to look again. Everything else than a release that
    /// can make their condition true has to call this after it did.
    #[inline]
    pub(crate) fn notify_waiters(&self) {
        if let Some(state) = &self.state {
            if state.waiters.load(Ordering::SeqCst) > 0 {
                let _guard = state.release_lock.lock().unwrap_or_else(|e| e.into_inner());
                state.release_cv.notify_all();
            }
        }
    }

    /// Block until `is_ready` returns true, looking again after every release of this tracker and
    /// every [`Self::notify_waiters`]. `is_ready` must not release memory of this tracker. Costs
    /// the hot `release()` path one load while no thread waits.
    pub(crate) fn wait_until(&self, mut is_ready: impl FnMut() -> bool) {
        let Some(state) = &self.state else {
            debug_assert!(is_ready(), "nothing is refused without a budget");
            return;
        };
        let mut guard = state.release_lock.lock().unwrap_or_else(|e| e.into_inner());
        // Before the first look, so that a release after it finds the waiter.
        state.waiters.fetch_add(1, Ordering::SeqCst);
        while !is_ready() {
            let _waits = self.probe.wait(Wait::Memory);
            guard = state.release_cv.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
        state.waiters.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A charge owned by one operator. Failed reservations do not alter the shared
/// tracker; dropping the owner returns exactly its successfully reserved bytes.
///
/// Hot per-group/per-row loops may call [`Self::add_buffered`], which checks out local
/// headroom in small chunks (`<= 64 KiB` when budget `>= 1 MiB`) so parallel workers do not
/// bounce the shared atomic counter on every row. [`Self::resize`] and [`Self::flush_headroom`]
/// return any unused headroom so logical and tracked totals match byte-for-byte.
#[derive(Debug, Default)]
pub(crate) struct MemoryReservation {
    tracker: MemoryTracker,
    bytes: usize,
    reserved: usize,
}

impl MemoryReservation {
    pub(crate) fn new(tracker: MemoryTracker) -> Self {
        Self {
            tracker: MemoryTracker {
                probe: tracker.probe.of_a_new_owner(),
                ..tracker
            },
            bytes: 0,
            reserved: 0,
        }
    }

    #[inline]
    pub(crate) fn is_enabled(&self) -> bool {
        self.tracker.state.is_some()
    }

    #[inline]
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn tracker(&self) -> MemoryTracker {
        self.tracker.clone()
    }

    /// Borrow the underlying tracker without cloning its `Arc` on hot admission paths.
    #[inline]
    pub(crate) fn tracker_ref(&self) -> &MemoryTracker {
        &self.tracker
    }

    #[cfg_attr(any(test, feature = "bench-internals"), track_caller)]
    pub(crate) fn add(&mut self, bytes: usize) -> StreamResult<()> {
        self.resize(self.bytes.saturating_add(bytes))
    }

    /// Increment this reservation by `delta`, borrowing local headroom in up to 64 KiB chunks
    /// when the budget is `>= 1 MiB` to eliminate cross-core atomic contention in tight loops.
    /// Falls back immediately to the exact delta if a buffered chunk would exceed the budget.
    #[inline]
    #[cfg_attr(any(test, feature = "bench-internals"), track_caller)]
    pub(crate) fn add_buffered(&mut self, delta: usize) -> StreamResult<()> {
        let Some(state) = &self.tracker.state else {
            self.bytes = self.bytes.saturating_add(delta);
            return Ok(());
        };
        let next = self.bytes.saturating_add(delta);
        if next <= self.reserved {
            self.bytes = next;
            return Ok(());
        }
        let exact_need = next - self.reserved;
        let min_chunk = if state.limit >= 1024 * 1024 {
            (state.limit / 256).min(64 * 1024)
        } else {
            0
        };
        let want = exact_need.max(min_chunk);
        let with = |more: usize| self.reserved.saturating_add(more);
        if want > exact_need && self.tracker.replace(self.reserved, with(want)).is_ok() {
            self.reserved = self.reserved.saturating_add(want);
            self.bytes = next;
            return Ok(());
        }
        self.tracker.replace(self.reserved, with(exact_need))?;
        self.reserved = self.reserved.saturating_add(exact_need);
        self.bytes = next;
        Ok(())
    }

    /// Release any unused buffered headroom back to the shared tracker.
    #[inline]
    pub(crate) fn flush_headroom(&mut self) {
        if self.reserved > self.bytes {
            self.tracker.release(self.reserved - self.bytes);
            self.reserved = self.bytes;
        }
    }

    /// Take over what `other` holds, on the same tracker: the total does not change, so a
    /// later [`Self::resize`] to less than both cannot fail.
    pub(crate) fn absorb(&mut self, mut other: Self) {
        self.bytes = self.bytes.saturating_add(std::mem::take(&mut other.bytes));
        self.reserved = self.reserved.saturating_add(std::mem::take(&mut other.reserved));
    }

    #[cfg_attr(any(test, feature = "bench-internals"), track_caller)]
    pub(crate) fn resize(&mut self, bytes: usize) -> StreamResult<()> {
        // Fixed-size accumulators do not allocate as their values change.
        // Avoid touching the shared atomic counter (or discarding buffered headroom) for no-ops.
        if bytes == self.bytes {
            return Ok(());
        }
        self.tracker.replace(self.reserved, bytes)?;
        self.bytes = bytes;
        self.reserved = bytes;
        Ok(())
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        self.tracker.release(self.reserved);
    }
}

/// Conservative retained allocation estimate, including vector spare capacity
/// and validity/selection bitmaps. Mixed values include an allowance for their
/// owned payload in addition to the allocated Value slots.
pub(crate) fn estimate_batch(batch: &crate::execution::batch::ColumnBatch) -> usize {
    use crate::execution::batch::TypedColumn;
    use crate::simd::selection::SelectionVector;
    use std::mem::size_of;

    let mut bytes = size_of::<crate::execution::batch::ColumnBatch>()
        + batch.names.capacity() * size_of::<String>()
        + batch.names.iter().map(String::capacity).sum::<usize>()
        + batch.columns.capacity() * size_of::<TypedColumn>();
    for column in &batch.columns {
        let (data_bytes, null, missing) = match column {
            TypedColumn::Int64 { data, null, missing } => (data.capacity() * size_of::<i64>(), null, missing),
            TypedColumn::Float64 { data, null, missing } => (data.capacity() * size_of::<f64>(), null, missing),
            TypedColumn::DateTime { data, null, missing } => (data.capacity() * size_of::<i64>(), null, missing),
            TypedColumn::Boolean { data, null, missing } => (data.words.capacity() * size_of::<u64>(), null, missing),
            TypedColumn::Utf8 {
                data,
                offsets,
                null,
                missing,
            } => (data.capacity() + offsets.capacity() * size_of::<u32>(), null, missing),
            TypedColumn::DictUtf8 {
                dict_data,
                dict_offsets,
                codes,
                null,
                missing,
            } => (
                dict_data.capacity() + dict_offsets.capacity() * size_of::<u32>() + codes.capacity() * size_of::<u16>(),
                null,
                missing,
            ),
            TypedColumn::Mixed { data, null, missing } => (
                data.capacity() * size_of::<Value>() + data.iter().map(estimate_value).sum::<usize>(),
                null,
                missing,
            ),
        };
        bytes = bytes
            .saturating_add(data_bytes)
            .saturating_add((null.words.capacity() + missing.words.capacity()) * size_of::<u64>());
    }
    if let SelectionVector::Bitmap(bitmap) = &batch.selection {
        bytes = bytes.saturating_add(bitmap.words.capacity() * size_of::<u64>());
    }
    bytes
}

pub(crate) fn estimate_record(record: &Record) -> usize {
    let vars_bytes: usize = record
        .to_variables()
        .iter()
        .map(|(key, value)| 48usize.saturating_add(key.len()).saturating_add(estimate_value(value)))
        .sum();
    let scopes_bytes: usize = record.scopes().map_or(0, |scopes| {
        64usize.saturating_add(
            scopes
                .iter()
                .map(|(key, value)| 48usize.saturating_add(key.len()).saturating_add(estimate_value(value)))
                .sum(),
        )
    });
    let hidden_bytes: usize = record.hidden().map_or(0, |hidden| {
        64usize.saturating_add(
            hidden
                .iter()
                .map(|(key, value)| 48usize.saturating_add(key.len()).saturating_add(estimate_value(value)))
                .sum(),
        )
    });
    64usize
        .saturating_add(vars_bytes)
        .saturating_add(scopes_bytes)
        .saturating_add(hidden_bytes)
}

pub(crate) fn estimate_values(values: &[Value]) -> usize {
    24usize.saturating_add(values.iter().map(estimate_value).sum())
}

pub(crate) fn estimate_value(value: &Value) -> usize {
    match value {
        Value::Int(_) | Value::Float(_) | Value::Boolean(_) => 16,
        Value::String(value) => 24usize.saturating_add(value.len()),
        Value::DateTime(_) => 24,
        Value::HttpRequest(value) => 48usize.saturating_add(value.to_string().len()),
        Value::Host(value) => 32usize.saturating_add(value.to_string().len()),
        Value::Null | Value::Missing => 8,
        Value::Object(values) => 64usize.saturating_add(
            values
                .iter()
                .map(|(key, value)| 48usize.saturating_add(key.len()).saturating_add(estimate_value(value)))
                .sum(),
        ),
        Value::Array(values) => 24usize.saturating_add(values.iter().map(estimate_value).sum()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unchanged_reservations_do_not_wait_for_other_operators() {
        let tracker = MemoryTracker::new(Some(100));
        let mut reservation = MemoryReservation::new(tracker.clone());
        reservation.add(30).unwrap();
        reservation.resize(30).unwrap();
        reservation.add(0).unwrap();
        assert_eq!(tracker.used(), 30);
        drop(reservation);
        assert_eq!(tracker.used(), 0);
    }

    #[test]
    fn absorbed_reservations_keep_the_total_and_then_shrink() {
        let tracker = MemoryTracker::new(Some(100));
        let mut first = MemoryReservation::new(tracker.clone());
        let mut second = MemoryReservation::new(tracker.clone());
        first.add(30).unwrap();
        second.add(70).unwrap();
        first.absorb(second);
        assert_eq!((first.bytes(), tracker.used()), (100, 100));
        first.resize(60).unwrap();
        assert_eq!(tracker.used(), 60);
        drop(first);
        assert_eq!(tracker.used(), 0);
    }

    #[test]
    fn failed_charges_leave_the_shared_budget_unchanged() {
        let memory = MemoryTracker::new(Some(100));
        memory.add(20).unwrap();
        assert!(memory.add(90).is_err());
        assert_eq!(memory.used(), 20);
        assert!(memory.replace(10, 100).is_err());
        assert_eq!(memory.used(), 20);
        memory.add(80).unwrap();
    }

    #[test]
    fn buffered_reservations_respect_limit_and_flush_headroom() {
        let tracker = MemoryTracker::new(Some(2 * 1024 * 1024));
        let mut r1 = MemoryReservation::new(tracker.clone());
        let mut r2 = MemoryReservation::new(tracker.clone());
        for _ in 0..1000 {
            r1.add_buffered(64).unwrap();
        }
        assert_eq!(r1.bytes(), 64_000);
        assert!(tracker.used() >= 64_000);
        r1.flush_headroom();
        assert_eq!(tracker.used(), 64_000);
        // Exact fallback when buffered chunk would exceed remaining limit.
        let remaining = 2 * 1024 * 1024 - 64_000;
        r2.add_buffered(remaining).unwrap();
        assert_eq!(tracker.used(), 2 * 1024 * 1024);
        assert!(r2.add_buffered(1).is_err());
        assert_eq!(tracker.used(), 2 * 1024 * 1024);
        drop(r1);
        drop(r2);
        assert_eq!(tracker.used(), 0);
    }

    #[test]
    fn reservations_release_only_their_own_bytes_and_rollback_failures() {
        let tracker = MemoryTracker::new(Some(100));
        let mut first = MemoryReservation::new(tracker.clone());
        let mut second = MemoryReservation::new(tracker.clone());
        first.add(30).unwrap();
        second.add(40).unwrap();
        assert!(first.resize(80).is_err());
        assert_eq!(first.bytes(), 30);
        assert_eq!(tracker.used(), 70);
        drop(second);
        assert_eq!(tracker.used(), 30);
        first.resize(90).unwrap();
        drop(first);
        assert_eq!(tracker.used(), 0);
    }
}

#[cfg(test)]
mod wait_tests {
    use super::*;
    use crate::execution::pipeline::test_support::within_patience;

    /// Every reservation needs the whole budget, so each thread goes on only when another one's
    /// release wakes it. There is no timeout that would hide a wake-up that is lost.
    #[test]
    fn a_release_wakes_whoever_waits_for_it() {
        within_patience(|| {
            const ROUNDS: usize = 2_000;
            let memory = MemoryTracker::new(Some(64));
            let threads: Vec<_> = (0..4)
                .map(|_| {
                    let memory = memory.clone();
                    std::thread::spawn(move || {
                        for _ in 0..ROUNDS {
                            let mut reservation = MemoryReservation::new(memory.clone());
                            memory.wait_until(|| reservation.resize(64).is_ok());
                            assert_eq!(memory.used(), 64);
                        }
                    })
                })
                .collect();
            threads.into_iter().for_each(|thread| thread.join().unwrap());
            assert_eq!(memory.used(), 0);
        });
    }

    #[test]
    fn a_waiter_looks_again_when_it_is_told_to() {
        within_patience(|| {
            use std::sync::atomic::AtomicBool;
            let memory = MemoryTracker::new(Some(1));
            let is_over = Arc::new(AtomicBool::new(false));
            let waiter = {
                let (memory, is_over) = (memory.clone(), is_over.clone());
                std::thread::spawn(move || memory.wait_until(|| is_over.load(Ordering::SeqCst)))
            };
            is_over.store(true, Ordering::SeqCst);
            memory.notify_waiters();
            waiter.join().unwrap();
        });
    }
}
