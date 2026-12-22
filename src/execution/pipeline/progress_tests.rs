//! The rules on their own, the exchange with threads, and a model of a budgeted scan of a stream
//! in which every order of events is tried.

use super::*;
use crate::execution::pipeline::test_support::within_patience;
use hashbrown::HashSet;

const BUDGET: usize = MIN_HASH_SPILL_BUDGET;

#[test]
fn a_window_admits_what_is_near_and_stops_what_is_useless() {
    let mut window = MorselWindow::new(10, 3);
    let admissions = |window: &MorselWindow| -> Vec<Admission> { (0..12).map(|m| window.admission(m)).collect() };
    use Admission::{Admit, Stop, Wait};
    assert_eq!(admissions(&window)[..4], [Admit, Admit, Admit, Wait]);
    assert_eq!(admissions(&window)[9..], [Wait, Stop, Stop]);
    window.advance();
    assert_eq!(admissions(&window)[..5], [Admit, Admit, Admit, Admit, Wait]);
    assert!(!window.wants(0) && window.wants(1) && window.is_due(1));

    // What comes after a failure is useless, also to those that wait for it. What comes before is
    // needed, since it can hold the first error.
    assert!(window.fail(5) && !window.fail(7));
    assert_eq!(admissions(&window)[1..7], [Admit, Admit, Admit, Wait, Stop, Stop]);
    assert!(window.wants(4) && !window.wants(5) && window.reaches(5) && !window.reaches(6));
    assert!(window.fail(2) && window.failed == 2);

    let mut window = MorselWindow::new(usize::MAX, 0);
    assert_eq!(
        [window.admission(0), window.admission(1)],
        [Admit, Wait],
        "the due morsel is always admitted"
    );
    window.total = 1;
    assert_eq!(
        window.admission(1),
        Stop,
        "the end of a stream ends the wait for what comes after it"
    );
    window.cancelled = true;
    assert_eq!(window.admission(0), Stop);
    assert!(!window.wants(0));
}

#[test]
fn only_the_item_that_is_next_passes_a_full_budget() {
    for budget in [1, BUDGET - 1, BUDGET, BUDGET + 1, 8 * BUDGET, usize::MAX] {
        for turn in [Turn::ReadAhead, Turn::Queued] {
            assert_eq!(turn.when_refused(budget), Refused::Wait, "{turn:?} at {budget}");
        }
        let expected = if budget < BUDGET {
            Refused::Fail
        } else {
            Refused::PassUncharged
        };
        assert_eq!(Turn::Next.when_refused(budget), expected, "{budget}");
        assert_eq!([Turn::Queued.headroom(budget), Turn::Next.headroom(budget)], [0, 0]);
        assert_eq!(Turn::ReadAhead.headroom(budget), budget / 4 * 3);
    }
}

/// Every wait of a worker ends when the scan does, whoever ends it.
#[test]
fn waits_end_with_a_failure_the_end_of_input_and_cancellation() {
    within_patience(|| {
        type End = fn(&OrderedExchange<u8>);
        let fails: End = |exchange| {
            exchange.fail(&mut exchange.lock(), 1);
        };
        let ends: End = |exchange| exchange.end_input(1);
        let cancels: End = |exchange| drop(exchange.cancel());
        for end in [fails, ends, cancels] {
            let exchange = Arc::new(OrderedExchange::<u8>::new(
                MorselWindow::new(usize::MAX, 1),
                &QueryProbe::default(),
            ));
            assert_eq!(exchange.claim(), Some(0));
            let claims: Vec<_> = (0..3)
                .map(|_| {
                    let exchange = exchange.clone();
                    std::thread::spawn(move || exchange.claim())
                })
                .collect();
            let admits = {
                let exchange = exchange.clone();
                std::thread::spawn(move || exchange.admit(1))
            };
            while exchange.lock().waiting() < 4 {
                std::thread::yield_now();
            }
            end(&exchange);
            assert!(claims.into_iter().all(|claim| claim.join().unwrap().is_none()));
            assert!(!admits.join().unwrap());
        }
    });
}

/// The thread that starts the workers is the consumer, and nobody moves the window while it
/// waits. First morsels are therefore what the window holds at that moment, and no more.
#[test]
fn whoever_starts_the_workers_claims_first_morsels_without_waiting() {
    within_patience(|| {
        let exchange = |total, width| {
            Arc::new(OrderedExchange::<u8>::new(
                MorselWindow::new(total, width),
                &QueryProbe::default(),
            ))
        };
        // One for each worker, where the input and the window have as many.
        assert_eq!(exchange(8, 4).claim_first(4), 0..4);
        assert_eq!(exchange(3, 4).claim_first(4), 0..3);
        let narrow = exchange(8, 2);
        assert_eq!(narrow.claim_first(4), 0..2);
        assert!(narrow.claim_first(4).is_empty(), "the window is full");
        assert_eq!(narrow.lock().waiting(), 0);

        // A worker that already runs takes the morsels of the workers that have not started. This
        // hung a scan: the starter claimed as a worker does, and waited for the window.
        let raced = exchange(8, 2);
        let ahead = raced.enter();
        assert_eq!(ahead.on_its_thread().claim(), Some(0));
        assert_eq!(raced.claim_first(2), 1..2);
        assert!(raced.claim_first(1).is_empty());
        // The worker waits for the consumer, as it should, and goes on when the window moves.
        let later = std::thread::spawn(move || ahead.on_its_thread().claim());
        while raced.lock().waiting() < 1 {
            std::thread::yield_now();
        }
        raced.advance(&mut raced.lock());
        assert_eq!(later.join().unwrap(), Some(2));

        let over = exchange(8, 4);
        drop(over.cancel());
        assert!(over.claim_first(4).is_empty());
    });
}

#[test]
fn a_consumer_does_not_wait_for_workers_that_are_gone() {
    within_patience(|| {
        let exchange = Arc::new(OrderedExchange::<Option<u8>>::new(
            MorselWindow::new(4, 2),
            &QueryProbe::default(),
        ));
        let guards = [exchange.enter(), exchange.enter()];
        let consumer = {
            let exchange = exchange.clone();
            std::thread::spawn(move || {
                let mut slots = exchange.lock();
                while !slots.is_abandoned() {
                    slots = exchange.wait_for_due(slots);
                }
            })
        };
        for guard in guards {
            // The second worker dies with a morsel in its hands.
            let worker = std::thread::spawn(move || {
                let _guard = guard;
                panic!("a worker that dies");
            });
            assert!(worker.join().is_err());
        }
        consumer.join().unwrap();
    });
}

/// A scan of a stream, small enough to try every order of events: the framer, a bounded channel,
/// workers, a consumer, and operators above it that keep part of the budget until they have seen the
/// whole input. The decisions are those of the pipeline ([`MorselWindow::admission`],
/// [`Turn::when_refused`]); locks and condition variables are modelled, with every choice of whom a
/// `notify_one` wakes.
mod model {
    use super::*;

    /// How the model differs from the pipeline: each is a rule that logq had, and that hung.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Rule {
        AsImplemented,
        /// Before `ba423ce`: a worker gave the receiver up before it waited for the window.
        ReceiverIsFreeWhileWaiting,
        /// Before `60d777b`: the batch that is next waits for room too.
        NextBatchWaits,
        /// Before `34a1918`: a chunk waits for room although none is left to give it back.
        NextChunkWaits,
        /// Before this module: the scan is stopped, and the framer's read is waited for.
        StopWaitsForRead,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    enum Worker {
        Idle,
        /// Has the receiver and waits for a chunk, asleep or not.
        Receiving,
        /// Has a chunk, and sleeps until its morsel is inside the window.
        AsleepForWindow(usize),
        WantsWindow(usize),
        /// Has a batch to hand on; `true` while it sleeps until there is room.
        HasBatch(usize, bool),
        Finishing(usize),
        Gone,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    enum Framer {
        /// Waits for input that comes, or that never does.
        Reading,
        /// Has a chunk to charge and send.
        HasChunk,
        Sending,
        Gone,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    struct State {
        window: MorselWindow,
        framer: Framer,
        /// Chunks that were cut, and those among them that no worker has scanned yet.
        cut: usize,
        live: usize,
        channel: usize,
        received: usize,
        /// The worker that has the receiver.
        receiver: Option<usize>,
        workers: Vec<Worker>,
        /// Batches by morsel: queued (charged or not), and whether the morsel is done.
        queued: Vec<(usize, usize)>,
        done: Vec<bool>,
        consumer_sleeps: bool,
        /// Units of the budget in use, besides what the operators above keep.
        charged: usize,
        chunk_charges: Vec<usize>,
        is_stopped: bool,
    }

    #[derive(Debug, Clone, Copy)]
    struct Scan {
        rule: Rule,
        workers: usize,
        chunks: usize,
        /// Room beside what the operators above keep, in batches or chunks.
        room: usize,
        /// The pipe stays open: the read after the last chunk never returns.
        is_open_pipe: bool,
        /// The consumer stops after this many morsels, as for an error or a LIMIT.
        stops_after: usize,
    }

    impl Scan {
        fn start(&self) -> State {
            State {
                window: MorselWindow::new(usize::MAX, self.workers),
                framer: Framer::Reading,
                cut: 0,
                live: 0,
                channel: 0,
                received: 0,
                receiver: None,
                workers: vec![Worker::Idle; self.workers],
                queued: vec![(0, 0); self.chunks],
                done: vec![false; self.chunks],
                consumer_sleeps: false,
                charged: 0,
                chunk_charges: vec![0; self.chunks],
                is_stopped: false,
            }
        }

        fn is_over(&self, state: &State) -> bool {
            let threads_are_gone = state.workers.iter().all(|worker| *worker == Worker::Gone);
            // A read that nobody waits for may go on.
            let framer_is_left = state.framer == Framer::Reading && self.rule != Rule::StopWaitsForRead;
            state.is_stopped && threads_are_gone && (state.framer == Framer::Gone || framer_is_left)
        }

        fn wake_consumer(state: &mut State) {
            state.consumer_sleeps = false;
        }

        fn wake_for_room(state: &mut State) {
            for worker in &mut state.workers {
                if let Worker::HasBatch(_, asleep) = worker {
                    *asleep = false;
                }
            }
        }

        fn wake_all(state: &mut State) {
            for worker in &mut state.workers {
                if let Worker::AsleepForWindow(morsel) = *worker {
                    *worker = Worker::WantsWindow(morsel);
                }
            }
            Self::wake_for_room(state);
            Self::wake_consumer(state);
        }

        fn stop(state: &mut State) {
            state.is_stopped = true;
            state.window.cancelled = true;
            Self::wake_all(state);
        }

        /// What each thread can do next. A state without a successor is where the scan ends or hangs.
        fn next(&self, state: &State) -> Vec<State> {
            let mut successors = Vec::new();
            self.step_framer(state, &mut successors);
            for worker in 0..self.workers {
                self.step_worker(state, worker, &mut successors);
            }
            self.step_consumer(state, &mut successors);
            successors
        }

        fn step_framer(&self, state: &State, successors: &mut Vec<State>) {
            let mut next = state.clone();
            let end = |next: &mut State| {
                next.framer = Framer::Gone;
                next.window.total = next.cut;
                Self::wake_all(next);
            };
            match state.framer {
                Framer::Reading if state.cut < self.chunks => {
                    if state.is_stopped {
                        end(&mut next);
                    } else {
                        next.framer = Framer::HasChunk;
                        next.live += 1;
                    }
                }
                Framer::Reading if self.is_open_pipe => return,
                Framer::Reading => end(&mut next),
                Framer::HasChunk => {
                    let turn = if state.live == 1 { Turn::Next } else { Turn::Queued };
                    if state.is_stopped {
                        next.live -= 1;
                        end(&mut next);
                    } else if state.charged < self.room {
                        next.charged += 1;
                        next.chunk_charges[state.cut] = 1;
                        next.framer = Framer::Sending;
                    } else if turn.when_refused(BUDGET) == Refused::Wait || self.rule == Rule::NextChunkWaits {
                        return;
                    } else {
                        next.framer = Framer::Sending;
                    }
                }
                Framer::Sending => {
                    let receivers_are_gone = state.workers.iter().all(|worker| *worker == Worker::Gone);
                    if receivers_are_gone {
                        next.live -= 1;
                        next.charged -= next.chunk_charges[state.cut];
                        end(&mut next);
                    } else if state.channel < 1 {
                        next.channel += 1;
                        next.cut += 1;
                        next.framer = Framer::Reading;
                    } else {
                        return;
                    }
                }
                Framer::Gone => return,
            }
            successors.push(next);
        }

        fn step_worker(&self, state: &State, id: usize, successors: &mut Vec<State>) {
            let mut next = state.clone();
            let set = |next: &mut State, worker: Worker| next.workers[id] = worker;
            let drop_chunk = |next: &mut State, morsel: usize| {
                next.live -= 1;
                next.charged -= std::mem::take(&mut next.chunk_charges[morsel]);
            };
            match state.workers[id] {
                Worker::Idle => {
                    if state.is_stopped {
                        set(&mut next, Worker::Gone);
                        self.leave(&mut next);
                    } else if state.receiver.is_none() {
                        next.receiver = Some(id);
                        set(&mut next, Worker::Receiving);
                    } else {
                        return;
                    }
                }
                Worker::Receiving => {
                    // The sender goes when the framer ends, or when a stop finds it reading.
                    let is_disconnected = state.framer == Framer::Gone
                        || (state.is_stopped && state.framer == Framer::Reading && self.rule != Rule::StopWaitsForRead);
                    if state.channel > 0 {
                        next.channel -= 1;
                        next.received += 1;
                        if self.rule == Rule::ReceiverIsFreeWhileWaiting {
                            next.receiver = None;
                        }
                        set(&mut next, Worker::WantsWindow(state.received));
                    } else if is_disconnected {
                        next.receiver = None;
                        set(&mut next, Worker::Gone);
                        self.leave(&mut next);
                    } else {
                        return;
                    }
                }
                Worker::WantsWindow(morsel) => {
                    let free = |next: &mut State| {
                        if next.receiver == Some(id) {
                            next.receiver = None;
                        }
                    };
                    match state.window.admission(morsel) {
                        Admission::Stop => {
                            free(&mut next);
                            drop_chunk(&mut next, morsel);
                            set(&mut next, Worker::Gone);
                            self.leave(&mut next);
                        }
                        Admission::Admit => {
                            free(&mut next);
                            set(&mut next, Worker::HasBatch(morsel, false));
                        }
                        Admission::Wait => set(&mut next, Worker::AsleepForWindow(morsel)),
                    }
                }
                Worker::AsleepForWindow(_) | Worker::HasBatch(_, true) | Worker::Gone => return,
                Worker::HasBatch(morsel, false) => {
                    if !state.window.wants(morsel) {
                        set(&mut next, Worker::Finishing(morsel));
                        successors.push(next);
                        return;
                    }
                    let turn = match state.window.is_due(morsel) {
                        false => Turn::ReadAhead,
                        true => Turn::Next,
                    };
                    // Read-ahead leaves room for the batch that is next.
                    let needed = if turn == Turn::ReadAhead { 2 } else { 1 };
                    let refused = turn.when_refused(BUDGET);
                    if state.charged + needed <= self.room {
                        next.charged += 1;
                        next.queued[morsel].0 += 1;
                    } else if refused == Refused::Wait || self.rule == Rule::NextBatchWaits {
                        set(&mut next, Worker::HasBatch(morsel, true));
                        successors.push(next);
                        return;
                    } else {
                        next.queued[morsel].1 += 1;
                    }
                    set(&mut next, Worker::Finishing(morsel));
                    if state.window.is_due(morsel) {
                        Self::wake_consumer(&mut next);
                    }
                }
                Worker::Finishing(morsel) => {
                    drop_chunk(&mut next, morsel);
                    next.done[morsel] = true;
                    set(&mut next, Worker::Idle);
                    if state.window.is_due(morsel) {
                        Self::wake_consumer(&mut next);
                    }
                }
            }
            successors.push(next);
        }

        fn leave(&self, next: &mut State) {
            if next.workers.iter().all(|worker| *worker == Worker::Gone) {
                Self::wake_consumer(next);
                // The receiver goes with the last worker, and the chunks in the channel with it.
                next.live -= std::mem::take(&mut next.channel);
                let left: usize = next.chunk_charges[next.received..next.cut]
                    .iter_mut()
                    .map(std::mem::take)
                    .sum();
                next.charged -= left;
            }
        }

        fn step_consumer(&self, state: &State, successors: &mut Vec<State>) {
            if state.consumer_sleeps || state.is_stopped {
                return;
            }
            let mut next = state.clone();
            let due = state.window.due;
            if state.window.is_complete() || due == self.stops_after {
                Self::stop(&mut next);
                next.charged -= state.queued.iter().map(|(charged, _)| charged).sum::<usize>();
                next.queued.iter_mut().for_each(|queued| *queued = (0, 0));
                successors.push(next);
                return;
            }
            let (charged, uncharged) = state.queued.get(due).copied().unwrap_or_default();
            if charged + uncharged > 0 {
                next.charged -= charged;
                next.queued[due] = (0, 0);
                Self::wake_for_room(&mut next);
                successors.push(next);
            } else if state.done.get(due) == Some(&true) {
                next.window.advance();
                Self::wake_for_room(&mut next);
                // One worker is woken, and it can be any that sleeps.
                let asleep = |worker: &Worker| matches!(worker, Worker::AsleepForWindow(_));
                if !state.workers.iter().any(asleep) {
                    successors.push(next);
                    return;
                }
                for (id, worker) in state.workers.iter().enumerate() {
                    if let Worker::AsleepForWindow(morsel) = *worker {
                        let mut woken = next.clone();
                        woken.workers[id] = Worker::WantsWindow(morsel);
                        successors.push(woken);
                    }
                }
            } else {
                next.consumer_sleeps = true;
                successors.push(next);
            }
        }

        /// Tries every order of events. Returns the number of states, or one in which nobody can go on
        /// although the scan is not over.
        fn explore(&self) -> Result<usize, Box<State>> {
            let mut seen = HashSet::new();
            let mut open = vec![self.start()];
            let most_outside = 2;
            while let Some(state) = open.pop() {
                if !seen.insert(state.clone()) {
                    continue;
                }
                // Read-ahead is bounded, and at most one batch and one chunk are outside the budget.
                assert!(state.received - state.window.due.min(state.received) <= 2 * self.workers);
                assert!(state.charged <= self.room, "{self:?}: {state:?}");
                let batches: usize = state.queued.iter().map(|(_, uncharged)| uncharged).sum();
                assert!(batches < most_outside, "{self:?}: {state:?}");
                let next = self.next(&state);
                if next.is_empty() {
                    if !self.is_over(&state) {
                        return Err(Box::new(state));
                    }
                    assert_eq!(state.charged, 0, "a reservation is left: {state:?}");
                }
                open.extend(next);
            }
            Ok(seen.len())
        }
    }

    fn scans(rule: Rule) -> impl Iterator<Item = Scan> {
        let sizes = [(1, 2), (2, 3), (2, 4), (3, 4)];
        sizes.into_iter().flat_map(move |(workers, chunks)| {
            [0, 1, 2, 3].into_iter().flat_map(move |room| {
                [usize::MAX, 0, 1, 2].into_iter().map(move |stops_after| Scan {
                    rule,
                    workers,
                    chunks,
                    room,
                    is_open_pipe: stops_after < chunks,
                    stops_after,
                })
            })
        })
    }

    #[test]
    fn no_order_of_events_leaves_a_scan_waiting() {
        let mut states = 0;
        for scan in scans(Rule::AsImplemented) {
            match scan.explore() {
                Ok(count) => states += count,
                Err(state) => panic!("{scan:?} hangs in {state:?}"),
            }
        }
        assert!(states > 10_000, "only {states} states");
    }

    /// The model finds the deadlocks that logq had, so it would find them again.
    #[test]
    fn the_rules_that_hung_hang_in_the_model() {
        for rule in [
            Rule::ReceiverIsFreeWhileWaiting,
            Rule::NextBatchWaits,
            Rule::NextChunkWaits,
            Rule::StopWaitsForRead,
        ] {
            assert!(
                scans(rule).any(|scan| scan.explore().is_err()),
                "{rule:?} does not hang"
            );
        }
    }
}

/// A scan of files, whose morsels any worker claims by number. The thread that starts the workers
/// is the one that consumes afterwards, so what it does before the last worker runs is part of the
/// model: it claims first morsels, starts the workers one at a time while those that already run go
/// on, and can fail to start one. Morsels can fail, and the consumer can stop early. The window is
/// the pipeline's ([`MorselWindow::claim`], [`MorselWindow::claim_first`], [`MorselWindow::fail`]).
mod files_model {
    use super::*;

    /// How the model differs from the pipeline. Each rule breaks one of the properties that
    /// [`Scan::explore`] checks, so that the check is known to see it.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Rule {
        AsImplemented,
        /// The attempt that `5f96466` describes: the starter claims the first morsel of each worker
        /// as a worker does, and waits for the window, which only it moves.
        StarterWaitsForWindow,
        /// The starter hands first morsels out and leaves them to be claimed.
        FirstMorselsStayUnclaimed,
        /// A failure ends the morsels before it too, though the first error can be in one of them
        /// and their output comes before the error.
        FailureEndsWhatComesBefore,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    enum Worker {
        NotStarted,
        Idle,
        AsleepForWindow,
        Has(usize),
        Gone,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    enum Starter {
        /// About to start this worker; all before it run.
        Starting(usize),
        /// Sleeps as a worker does, with the claim for this worker ([`Rule::StarterWaitsForWindow`]).
        AsleepForWindow(usize),
        Consuming,
        /// Sleeps until the due morsel has its result or the last worker leaves.
        AsleepForDue,
        Ended(End),
    }

    /// How the scan ended for the consumer.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    enum End {
        Complete,
        /// The error of this morsel.
        Error(usize),
        /// It wanted no more, as for a LIMIT.
        Stopped,
        /// A worker could not be started.
        StartFailed,
        /// Every worker left, and the due morsel has no result.
        Abandoned,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    struct State {
        window: MorselWindow,
        starter: Starter,
        workers: Vec<Worker>,
        /// The morsels that the starter claimed for the workers, until each takes its own.
        first: Vec<Option<usize>>,
        /// How often each morsel was claimed, and its result once it has one: `true` for output.
        claims: Vec<u8>,
        results: Vec<Option<bool>>,
        /// The morsels whose output the consumer took.
        taken: usize,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Fault {
        /// Nobody can go on, and the scan is not over.
        Hangs,
        ClaimedTwice,
        /// The scan is over, with another end than the input and the consumer make certain.
        WrongEnd,
    }

    #[derive(Debug, Clone, Copy)]
    struct Scan {
        rule: Rule,
        workers: usize,
        files: usize,
        width: usize,
        /// Whether the starter claims first morsels (aggregation) or leaves all to the workers.
        claims_first: bool,
        /// The morsels that fail, as bits.
        fails: usize,
        /// The consumer stops after this many morsels.
        stops_after: usize,
        /// How many workers can be started.
        starts: usize,
    }

    impl Scan {
        fn start(&self) -> State {
            let mut state = State {
                window: MorselWindow::new(self.files, self.width),
                starter: Starter::Starting(0),
                workers: vec![Worker::NotStarted; self.workers],
                first: vec![None; self.workers],
                claims: vec![0; self.files],
                results: vec![None; self.files],
                taken: 0,
            };
            if self.claims_first && self.rule != Rule::StarterWaitsForWindow {
                let unclaimed = state.window.unclaimed;
                for (worker, morsel) in state.window.claim_first(self.workers).enumerate() {
                    state.first[worker] = Some(morsel);
                    state.claims[morsel] += 1;
                }
                if self.rule == Rule::FirstMorselsStayUnclaimed {
                    state.window.unclaimed = unclaimed;
                }
            }
            state
        }

        fn fails(&self, morsel: usize) -> bool {
            self.fails >> morsel & 1 == 1
        }

        /// The end that the input and the consumer make certain, in whichever order threads run.
        fn expected_end(&self) -> (End, usize) {
            let first_failure = (0..self.files).find(|morsel| self.fails(*morsel));
            if self.starts < self.workers {
                return (End::StartFailed, 0);
            }
            // The consumer looks at how much it has before it looks at the due morsel.
            let stops_first = self.stops_after < self.files && self.stops_after <= first_failure.unwrap_or(usize::MAX);
            match first_failure {
                _ if stops_first => (End::Stopped, self.stops_after),
                Some(morsel) => (End::Error(morsel), morsel),
                None => (End::Complete, self.files),
            }
        }

        fn wake_for_window(state: &mut State) {
            for worker in &mut state.workers {
                if *worker == Worker::AsleepForWindow {
                    *worker = Worker::Idle;
                }
            }
            if let Starter::AsleepForWindow(worker) = state.starter {
                state.starter = Starter::Starting(worker);
            }
        }

        fn wake_consumer(state: &mut State) {
            if state.starter == Starter::AsleepForDue {
                state.starter = Starter::Consuming;
            }
        }

        fn end(state: &mut State, end: End) {
            state.starter = Starter::Ended(end);
            state.window.cancelled = true;
            Self::wake_for_window(state);
        }

        fn claim(state: &mut State) -> Result<usize, Admission> {
            let morsel = state.window.claim()?;
            state.claims[morsel] += 1;
            Ok(morsel)
        }

        fn next(&self, state: &State) -> Vec<State> {
            let mut successors = Vec::new();
            self.step_starter(state, &mut successors);
            for worker in 0..self.workers {
                self.step_worker(state, worker, &mut successors);
            }
            successors
        }

        fn step_starter(&self, state: &State, successors: &mut Vec<State>) {
            let mut next = state.clone();
            match state.starter {
                Starter::AsleepForWindow(_) | Starter::AsleepForDue | Starter::Ended(_) => return,
                Starter::Starting(worker) if worker == self.workers => next.starter = Starter::Consuming,
                Starter::Starting(worker) if worker == self.starts => Self::end(&mut next, End::StartFailed),
                Starter::Starting(worker) => {
                    if self.claims_first && self.rule == Rule::StarterWaitsForWindow {
                        match Self::claim(&mut next) {
                            Ok(morsel) => next.first[worker] = Some(morsel),
                            Err(Admission::Wait) => {
                                next.starter = Starter::AsleepForWindow(worker);
                                successors.push(next);
                                return;
                            }
                            Err(_) => {}
                        }
                    }
                    next.workers[worker] = next.first[worker].take().map_or(Worker::Idle, Worker::Has);
                    next.starter = Starter::Starting(worker + 1);
                }
                Starter::Consuming => return self.step_consumer(state, successors),
            }
            successors.push(next);
        }

        fn step_consumer(&self, state: &State, successors: &mut Vec<State>) {
            let mut next = state.clone();
            let due = state.window.due;
            if state.window.is_complete() {
                Self::end(&mut next, End::Complete);
            } else if state.taken == self.stops_after {
                Self::end(&mut next, End::Stopped);
            } else if state.results[due] == Some(false) {
                Self::end(&mut next, End::Error(due));
            } else if state.results[due] == Some(true) {
                next.window.advance();
                next.taken += 1;
                // One worker is woken, and it can be any that sleeps.
                let sleepers = (0..self.workers).filter(|id| state.workers[*id] == Worker::AsleepForWindow);
                successors.extend(sleepers.map(|id| {
                    let mut woken = next.clone();
                    woken.workers[id] = Worker::Idle;
                    woken
                }));
                if state.workers.contains(&Worker::AsleepForWindow) {
                    return;
                }
            } else if state.workers.iter().all(|worker| *worker == Worker::Gone) {
                Self::end(&mut next, End::Abandoned);
            } else {
                next.starter = Starter::AsleepForDue;
            }
            successors.push(next);
        }

        fn step_worker(&self, state: &State, id: usize, successors: &mut Vec<State>) {
            let mut next = state.clone();
            match state.workers[id] {
                Worker::NotStarted | Worker::AsleepForWindow | Worker::Gone => return,
                Worker::Idle => match Self::claim(&mut next) {
                    Ok(morsel) => next.workers[id] = Worker::Has(morsel),
                    Err(Admission::Wait) => next.workers[id] = Worker::AsleepForWindow,
                    Err(_) => {
                        next.workers[id] = Worker::Gone;
                        if next.workers.iter().all(|worker| *worker == Worker::Gone) {
                            Self::wake_consumer(&mut next);
                        }
                    }
                },
                Worker::Has(morsel) => {
                    let has_failed_before = state.window.failed != usize::MAX;
                    if self.fails(morsel) && next.window.fail(morsel) {
                        Self::wake_for_window(&mut next);
                    }
                    let reaches = match self.rule {
                        Rule::FailureEndsWhatComesBefore => !has_failed_before && next.window.reaches(morsel),
                        _ => next.window.reaches(morsel),
                    };
                    if reaches {
                        next.results[morsel] = Some(!self.fails(morsel));
                        if next.window.is_due(morsel) {
                            Self::wake_consumer(&mut next);
                        }
                    }
                    next.workers[id] = Worker::Idle;
                }
            }
            successors.push(next);
        }

        /// Tries every order of events, and returns the number of states. No morsel is claimed
        /// twice, and where nobody can go on the scan is over: every thread that started has left,
        /// and the consumer has the end that [`Self::expected_end`] says, after the output of
        /// every morsel before it. A scan that is complete has claimed every morsel once.
        fn explore(&self) -> Result<usize, (Fault, Box<State>)> {
            let mut seen = HashSet::new();
            let mut open = vec![self.start()];
            while let Some(state) = open.pop() {
                if !seen.insert(state.clone()) {
                    continue;
                }
                if state.claims.iter().any(|claims| *claims > 1) {
                    return Err((Fault::ClaimedTwice, Box::new(state)));
                }
                let next = self.next(&state);
                if next.is_empty() {
                    let Starter::Ended(end) = state.starter else {
                        return Err((Fault::Hangs, Box::new(state)));
                    };
                    let have_left = |worker: &Worker| matches!(worker, Worker::Gone | Worker::NotStarted);
                    if !state.workers.iter().all(have_left) {
                        return Err((Fault::Hangs, Box::new(state)));
                    }
                    let is_all_claimed = end != End::Complete || state.claims.iter().all(|claims| *claims == 1);
                    if (end, state.taken) != self.expected_end() || !is_all_claimed {
                        return Err((Fault::WrongEnd, Box::new(state)));
                    }
                }
                open.extend(next);
            }
            Ok(seen.len())
        }
    }

    /// Up to three workers and four files, with windows smaller than, as large as and larger than
    /// the number of workers.
    fn scans(rule: Rule) -> impl Iterator<Item = Scan> {
        let sizes = [(1, 1), (1, 3), (2, 1), (2, 2), (2, 3), (2, 4), (3, 2), (3, 4)];
        let scans = sizes.into_iter().flat_map(move |(workers, files)| {
            let last = 1 << (files - 1);
            [1, 2, 3, usize::MAX].into_iter().flat_map(move |width| {
                [0, 1, 2, last, 1 | last, 3 & (2 * last - 1)]
                    .into_iter()
                    .flat_map(move |fails| {
                        [usize::MAX, 0, 1, 2].into_iter().flat_map(move |stops_after| {
                            [workers, workers - 1].into_iter().map(move |starts| Scan {
                                rule,
                                workers,
                                files,
                                width,
                                claims_first: true,
                                fails,
                                stops_after,
                                starts,
                            })
                        })
                    })
            })
        });
        scans.flat_map(|scan| [true, false].map(|claims_first| Scan { claims_first, ..scan }))
    }

    #[test]
    fn no_order_of_events_leaves_a_scan_of_files_waiting_or_ends_it_wrongly() {
        let mut states = 0;
        for scan in scans(Rule::AsImplemented) {
            match scan.explore() {
                Ok(count) => states += count,
                Err(fault) => panic!("{scan:?}: {fault:?}"),
            }
        }
        assert!(states > 100_000, "only {states} states");
    }

    /// Three files, two workers and a window of two is where the starter hung.
    #[test]
    fn the_scan_that_hung_its_starter_is_in_the_model() {
        let scan = Scan {
            rule: Rule::StarterWaitsForWindow,
            workers: 2,
            files: 3,
            width: 2,
            claims_first: true,
            fails: 0,
            stops_after: usize::MAX,
            starts: 2,
        };
        let Err((Fault::Hangs, state)) = scan.explore() else {
            panic!("{scan:?} does not hang")
        };
        assert_eq!(state.starter, Starter::AsleepForWindow(1), "{state:?}");
        let as_implemented = Scan {
            rule: Rule::AsImplemented,
            ..scan
        };
        assert!(as_implemented.explore().is_ok());
    }

    /// The model sees each fault that it is there to see.
    #[test]
    fn rules_that_are_wrong_fail_in_the_model_of_files() {
        let faults = |rule| -> Vec<Fault> {
            let faults = scans(rule).filter_map(|scan| scan.explore().err());
            faults.map(|(fault, _)| fault).collect()
        };
        let hangs = faults(Rule::StarterWaitsForWindow);
        assert!(
            !hangs.is_empty() && hangs.iter().all(|fault| *fault == Fault::Hangs),
            "{hangs:?}"
        );
        assert!(faults(Rule::FirstMorselsStayUnclaimed).contains(&Fault::ClaimedTwice));
        let ends = faults(Rule::FailureEndsWhatComesBefore);
        assert!(!ends.is_empty() && !ends.contains(&Fault::ClaimedTwice), "{ends:?}");
    }
}
