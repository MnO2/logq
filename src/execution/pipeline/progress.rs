//! How a parallel scan keeps going: what each thread may do next, and who wakes it.
//!
//! Workers produce the output of morsels, and one consumer takes it in input order. The rules are
//! plain functions of plain data, so that they can be tested without threads:
//! - [`MorselWindow`] decides which morsels may be worked on, and which one is due;
//! - [`Turn::when_refused`] decides what an item does that finds no room in `--max-memory`.
//!
//! [`OrderedExchange`] applies the window with locks and condition variables. `MemoryTracker`
//! (`execution/memory.rs`) counts bytes and knows nothing about turns.
//!
//! **Why nothing waits for ever.** The due morsel is always inside the window, so the worker that
//! has it never waits for the window. Its next batch never waits for memory unless the consumer
//! still has an earlier one to take. The framer of a stream never waits for memory if no chunk is
//! left that a worker could give back. So whatever the operators above keep, the item that they
//! wait for gets through, and every other wait ends when it does.
//!
//! The consumer waits for output of the due morsel and for nothing else. It alone moves the window,
//! so a wait of its own for the window would be for itself. Waiting for the window is therefore a
//! method of [`Worker`], which a thread gets on itself and cannot hand on. The thread that starts
//! the workers has [`OrderedExchange::claim_first`] only, which takes what the window holds and
//! never waits. (It once claimed a first morsel for each worker as a worker does. One that was
//! already running took the last morsel inside the window, and the scan hung.)
//!
//! Two models try every order of events of a small scan with these rules (`progress_tests.rs`):
//! one of a stream under a budget, and one of files, from the first morsels that the starter claims
//! to the end, with workers that start late or not at all, morsels that fail and a consumer that
//! stops. Each model also runs rules that are wrong on purpose, and has to find what they break.
//!
//! | Who waits | For what | Ended by |
//! | --- | --- | --- |
//! | worker, [`Worker::claim`] and [`Worker::admit`] | its morsel inside the window | the consumer when it advances (one worker each time); a failure, the end of the input or cancellation (all) |
//! | worker, `ChunkFeed::next` | a chunk | the framer when it sends one or ends |
//! | worker, [`OrderedExchange::wait_for_room`] | memory for its batch | the consumer when it takes a batch or advances; a failure or cancellation |
//! | worker, `push_batch` | room in its slot's queue | the consumer when it takes a batch; a failure or cancellation |
//! | consumer, [`OrderedExchange::wait_for_due`] | output of the due morsel | the worker that has it; the framer at the end of the input; the last worker that leaves |
//! | framer, channel | a free place | a worker when it receives; the last worker that leaves |
//! | framer, `ChunkCharge::grow` | room for its chunk | any release of the query's memory; a chunk that is dropped; cancellation |
//! | framer, its input | data | the writer of the pipe, whom nobody here can wake: see `chunked.rs` |
//!
//! Every wait looks at its condition again under the lock that the condition changes under, so no
//! wake-up is lost between looking and sleeping. One condition can change elsewhere: operators above
//! can release memory while read-ahead waits for room. It then waits for the consumer's next step,
//! which costs time at most, since the batch that is next does not depend on it.
//!
//! Locks are taken in this order: the chunk receiver, the exchange, the memory tracker, the framer's
//! link. Only the first is held across a wait, and it keeps out nobody who could end that wait.

use crate::execution::probe::{QueryProbe, ThreadProbe, Wait};
use crate::execution::spill::MIN_HASH_SPILL_BUDGET;
use std::collections::VecDeque;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

/// Which morsels may be worked on. Morsels are numbered in input order.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct MorselWindow {
    /// The morsel whose output the consumer takes next. All before it are done with.
    due: usize,
    /// The first morsel that no worker has claimed, where workers claim them by number.
    unclaimed: usize,
    /// The number of morsels; `usize::MAX` until the framer has seen the end of a stream.
    total: usize,
    /// How many morsels from the due one on may be open, which bounds what is read ahead.
    width: usize,
    /// The first morsel that failed. What comes after it is not needed, what comes before is.
    failed: usize,
    cancelled: bool,
}

/// Whether a worker may work on a morsel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Admission {
    Admit,
    /// It is too far ahead of the consumer.
    Wait,
    /// Its output is of no use, and neither is that of any morsel after it.
    Stop,
}

impl MorselWindow {
    pub(crate) fn new(total: usize, width: usize) -> Self {
        MorselWindow {
            due: 0,
            unclaimed: 0,
            total,
            width: width.max(1),
            failed: usize::MAX,
            cancelled: false,
        }
    }

    pub(crate) fn admission(&self, morsel: usize) -> Admission {
        if self.cancelled || morsel >= self.total || morsel >= self.failed {
            Admission::Stop
        } else if morsel < self.due.saturating_add(self.width) {
            Admission::Admit
        } else {
            Admission::Wait
        }
    }

    /// Claim the first morsel that no worker has, where workers claim them by number: the morsel,
    /// or why there is none to work on now.
    pub(crate) fn claim(&mut self) -> Result<usize, Admission> {
        let morsel = self.unclaimed;
        match self.admission(morsel) {
            Admission::Admit => {
                self.unclaimed += 1;
                Ok(morsel)
            }
            refused => Err(refused),
        }
    }

    /// Claim a morsel for each of `workers`, as far as the window holds them now.
    pub(crate) fn claim_first(&mut self, workers: usize) -> std::ops::Range<usize> {
        let first = self.unclaimed;
        while self.unclaimed - first < workers && self.claim().is_ok() {}
        first..self.unclaimed
    }

    /// Whether the consumer still wants output of an admitted morsel. Of one that failed it wants
    /// the error only ([`Self::reaches`]).
    pub(crate) fn wants(&self, morsel: usize) -> bool {
        self.reaches(morsel) && morsel != self.failed
    }

    /// Whether the consumer gets to an admitted morsel at all.
    fn reaches(&self, morsel: usize) -> bool {
        !self.cancelled && self.due <= morsel && morsel <= self.failed
    }

    pub(crate) fn is_due(&self, morsel: usize) -> bool {
        morsel == self.due
    }

    /// Whether the consumer has taken every morsel.
    pub(crate) fn is_complete(&self) -> bool {
        self.due >= self.total
    }

    pub(crate) fn advance(&mut self) {
        self.due += 1;
    }

    /// Whether the consumer has taken the first failure, after which nothing comes.
    pub(crate) fn is_past_failure(&self) -> bool {
        self.due > self.failed
    }

    /// Record a failed morsel. Returns whether it is the first one in input order so far.
    pub(crate) fn fail(&mut self, morsel: usize) -> bool {
        let is_first = morsel < self.failed;
        self.failed = self.failed.min(morsel);
        is_first
    }
}

/// Where a batch or a chunk in flight stands in the order in which its reader takes them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Turn {
    /// Its morsel is not due yet.
    ReadAhead,
    /// The reader still has one before it to take, whose room then comes back.
    Queued,
    /// The reader waits for this one, or will once it is done with the one before. Nothing comes
    /// back until it has it.
    Next,
}

/// What an item in flight does when `--max-memory` has no room for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refused {
    Wait,
    /// Pass on uncharged. The item is in flight, not retained: one thread charges nothing for the
    /// batch or the block that it is reading either, and the operators above spill what they keep.
    /// At most one batch and one chunk that a scan hands on are outside the budget at a time,
    /// because only one can be next. A worker that reads its own batches (top-N) has one each.
    PassUncharged,
    /// The operators above cannot spill below this budget, so the query does not fit.
    Fail,
}

impl Turn {
    pub(crate) fn when_refused(self, budget: usize) -> Refused {
        match self {
            Turn::ReadAhead | Turn::Queued => Refused::Wait,
            Turn::Next if budget >= MIN_HASH_SPILL_BUDGET => Refused::PassUncharged,
            Turn::Next => Refused::Fail,
        }
    }

    /// What the item leaves free: read-ahead leaves three quarters of the budget to what is due and
    /// to the operators above.
    pub(crate) fn headroom(self, budget: usize) -> usize {
        match self {
            Turn::ReadAhead => (budget / 4).saturating_mul(3),
            Turn::Queued | Turn::Next => 0,
        }
    }
}

/// The open morsels of a window, each with a slot for its output.
#[derive(Debug)]
pub(crate) struct Slots<S> {
    pub(crate) window: MorselWindow,
    /// Those of the morsels from the due one on that were admitted.
    slots: VecDeque<S>,
    /// The workers that have not left.
    workers: usize,
    /// Workers that wait for the window.
    waiting: usize,
    consumer_waits: bool,
}

impl<S: Default> Slots<S> {
    /// The slot of an admitted morsel, unless its output is no longer wanted.
    pub(crate) fn wanted(&mut self, morsel: usize) -> Option<&mut S> {
        if !self.window.wants(morsel) {
            return None;
        }
        self.reached(morsel)
    }

    fn reached(&mut self, morsel: usize) -> Option<&mut S> {
        if !self.window.reaches(morsel) {
            return None;
        }
        self.slots.get_mut(morsel - self.window.due)
    }

    /// The slot of the due morsel, if a worker was admitted to it.
    pub(crate) fn due(&mut self) -> Option<&mut S> {
        self.slots.front_mut()
    }

    /// The slots of the morsels after `morsel`.
    pub(crate) fn after(&mut self, morsel: usize) -> impl Iterator<Item = &mut S> {
        let index = (morsel + 1).saturating_sub(self.window.due);
        self.slots.iter_mut().skip(index)
    }

    /// Whether every worker has left.
    pub(crate) fn is_abandoned(&self) -> bool {
        self.workers == 0
    }

    /// How many workers wait for the window.
    #[cfg(test)]
    pub(crate) fn waiting(&self) -> usize {
        self.waiting
    }

    fn open(&mut self, morsel: usize) {
        while self.slots.len() <= morsel - self.window.due {
            self.slots.push_back(S::default());
        }
    }
}

/// Hands the output of morsels from the workers to the consumer, in input order.
pub(crate) struct OrderedExchange<S> {
    slots: Mutex<Slots<S>>,
    /// Workers that wait for the window.
    admitted: Condvar,
    /// Workers that wait for memory for a batch.
    room: Condvar,
    /// The consumer, waiting for output of the due morsel.
    due: Condvar,
    /// [`MorselWindow::cancelled`] for code that has no use for the lock: readers and operators
    /// look at it between blocks.
    cancelled: Arc<AtomicBool>,
    /// That of the query, for its threads and their waits.
    probe: QueryProbe,
}

impl<S: Default> OrderedExchange<S> {
    pub(crate) fn new(window: MorselWindow, probe: &QueryProbe) -> Self {
        OrderedExchange {
            slots: Mutex::new(Slots {
                slots: VecDeque::with_capacity(window.width.min(64)),
                window,
                workers: 0,
                waiting: 0,
                consumer_waits: false,
            }),
            admitted: Condvar::new(),
            room: Condvar::new(),
            due: Condvar::new(),
            cancelled: Arc::new(AtomicBool::new(false)),
            probe: probe.clone(),
        }
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, Slots<S>> {
        self.slots.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn cancelled(&self) -> &Arc<AtomicBool> {
        &self.cancelled
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Claim a first morsel for each of `workers` that are about to start, before any of them
    /// runs: then every worker has work, however late its thread starts. Takes the morsels that
    /// are inside the window and never waits, so the thread that starts the workers can call it.
    pub(crate) fn claim_first(&self, workers: usize) -> std::ops::Range<usize> {
        let mut slots = self.lock();
        let claimed = slots.window.claim_first(workers);
        if let Some(last) = claimed.clone().last() {
            slots.open(last);
        }
        claimed
    }

    /// Claim the next morsel. Waits for the window; `None` if no morsel is left to work on. Any
    /// worker can take any morsel, so it does not matter which one a wake-up reaches.
    fn claim(&self) -> Option<usize> {
        let mut slots = self.lock();
        loop {
            match slots.window.claim() {
                Ok(morsel) => {
                    slots.open(morsel);
                    return Some(morsel);
                }
                Err(Admission::Wait) => slots = self.wait_for_window(slots),
                Err(_) => return None,
            }
        }
    }

    /// Wait until `morsel`, which this worker has in its hands, is inside the window; `false` if it
    /// is not needed. The consumer wakes one worker for each morsel that it takes, so only the
    /// worker with the next morsel may wait here: another one could take its wake-up and go back to
    /// sleep. `ChunkFeed::next` keeps the others out.
    fn admit(&self, morsel: usize) -> bool {
        let mut slots = self.lock();
        loop {
            match slots.window.admission(morsel) {
                Admission::Stop => return false,
                Admission::Admit => {
                    slots.open(morsel);
                    return true;
                }
                Admission::Wait => slots = self.wait_for_window(slots),
            }
        }
    }

    fn wait_for_window<'a>(&'a self, mut slots: MutexGuard<'a, Slots<S>>) -> MutexGuard<'a, Slots<S>> {
        let _waits = self.probe.wait(Wait::Window);
        slots.waiting += 1;
        slots = wait(&self.admitted, slots);
        slots.waiting -= 1;
        slots
    }

    /// Put output into the slot of `morsel`, and wake the consumer if that is what it waits for.
    /// Does nothing if the morsel is no longer wanted.
    pub(crate) fn update(&self, slots: MutexGuard<'_, Slots<S>>, morsel: usize, change: impl FnOnce(&mut S)) {
        if slots.window.wants(morsel) {
            self.finish(slots, morsel, change);
        }
    }

    /// [`Self::update`] with the last word of a morsel, which can be its error.
    pub(crate) fn finish(&self, mut slots: MutexGuard<'_, Slots<S>>, morsel: usize, change: impl FnOnce(&mut S)) {
        let Some(slot) = slots.reached(morsel) else {
            return;
        };
        change(slot);
        let wakes = slots.window.is_due(morsel) && std::mem::take(&mut slots.consumer_waits);
        drop(slots);
        if wakes {
            self.due.notify_one();
        }
    }

    /// Record that `morsel` failed: the workers that wait for later ones are done.
    pub(crate) fn fail(&self, slots: &mut Slots<S>, morsel: usize) -> bool {
        let is_first = slots.window.fail(morsel);
        if is_first {
            self.admitted.notify_all();
            self.room.notify_all();
        }
        is_first
    }

    /// The framer has seen the end of the input, `total` morsels long.
    pub(crate) fn end_input(&self, total: usize) {
        let mut slots = self.lock();
        slots.window.total = total;
        slots.consumer_waits = false;
        drop(slots);
        self.due.notify_all();
        self.admitted.notify_all();
    }

    /// The consumer waits until something about the due morsel changes.
    pub(crate) fn wait_for_due<'a>(&'a self, mut slots: MutexGuard<'a, Slots<S>>) -> MutexGuard<'a, Slots<S>> {
        let _waits = self.probe.wait(Wait::Due);
        slots.consumer_waits = true;
        slots = wait(&self.due, slots);
        slots.consumer_waits = false;
        slots
    }

    /// The consumer is done with the due morsel: the next one is due, and one more is inside the
    /// window.
    pub(crate) fn advance(&self, slots: &mut Slots<S>) -> Option<S> {
        slots.window.advance();
        if slots.waiting > 0 {
            self.admitted.notify_one();
        }
        self.room.notify_all();
        slots.slots.pop_front()
    }

    /// A worker waits for memory, or for its morsel to be due.
    pub(crate) fn wait_for_room<'a>(&'a self, slots: MutexGuard<'a, Slots<S>>) -> MutexGuard<'a, Slots<S>> {
        let _waits = self.probe.wait(Wait::Room);
        wait(&self.room, slots)
    }

    /// The consumer has given the memory of a batch back.
    pub(crate) fn wake_for_room(&self) {
        self.room.notify_all();
    }

    /// Nobody wants more output. Returns the slots, which the caller drops without the lock: what
    /// they hold gives memory back, and that takes a lock of its own.
    pub(crate) fn cancel(&self) -> VecDeque<S> {
        self.cancelled.store(true, Ordering::Release);
        let mut slots = self.lock();
        slots.window.cancelled = true;
        let open = std::mem::take(&mut slots.slots);
        drop(slots);
        self.admitted.notify_all();
        self.room.notify_all();
        self.due.notify_all();
        open
    }

    /// Count a worker until the guard is dropped, also by a panic: a consumer must not wait for
    /// workers that are gone.
    pub(crate) fn enter(self: &Arc<Self>) -> WorkerGuard<S> {
        self.lock().workers += 1;
        WorkerGuard {
            exchange: self.clone(),
            _thread: self.probe.thread(),
        }
    }
}

pub(crate) struct WorkerGuard<S: Default> {
    exchange: Arc<OrderedExchange<S>>,
    _thread: ThreadProbe,
}

impl<S: Default> WorkerGuard<S> {
    /// The worker's side of the exchange. Call on the worker's own thread.
    pub(crate) fn on_its_thread(&self) -> Worker<'_, S> {
        Worker {
            exchange: &self.exchange,
            stays_on_its_thread: PhantomData,
        }
    }
}

/// A worker on its own thread, which may wait for the window. The consumer must not: nobody else
/// would move it. So the handle cannot be sent to another thread, and a thread that only starts
/// workers has none to claim with.
pub(crate) struct Worker<'a, S: Default> {
    exchange: &'a Arc<OrderedExchange<S>>,
    stays_on_its_thread: PhantomData<*const ()>,
}

impl<S: Default> Worker<'_, S> {
    pub(crate) fn exchange(&self) -> &Arc<OrderedExchange<S>> {
        self.exchange
    }

    /// [`OrderedExchange::claim`].
    pub(crate) fn claim(&self) -> Option<usize> {
        self.exchange.claim()
    }

    /// [`OrderedExchange::admit`].
    pub(crate) fn admit(&self, morsel: usize) -> bool {
        self.exchange.admit(morsel)
    }
}

impl<S: Default> Drop for WorkerGuard<S> {
    fn drop(&mut self) {
        let mut slots = self.exchange.lock();
        slots.workers -= 1;
        if slots.workers == 0 {
            slots.consumer_waits = false;
            drop(slots);
            self.exchange.due.notify_all();
        }
    }
}

pub(crate) fn wait<'a, T>(condition: &Condvar, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
    condition.wait(guard).unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
#[path = "progress_tests.rs"]
mod tests;
