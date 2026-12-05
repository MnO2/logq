//! Ordered parallel production: worker threads compute `produce(0)`, `produce(1)`, … and the
//! consumer receives the results in index order. Workers run at most `window` items ahead of
//! the consumer, so the results waiting to be taken stay bounded however slow the consumer is.

use std::collections::VecDeque;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;

struct State<T> {
    next_claim: usize,
    next_emit: usize,
    /// Results of items `next_emit..`, `None` while an item is still being produced.
    slots: VecDeque<Option<T>>,
    cancelled: bool,
    failed: bool,
}

struct Shared<T> {
    state: Mutex<State<T>>,
    /// Signals the consumer: the next item is ready, or a worker failed.
    ready: Condvar,
    /// Signals the workers: the consumer took an item, or cancelled.
    space: Condvar,
    count: usize,
    window: usize,
}

impl<T> Shared<T> {
    fn lock(&self) -> MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// A worker produced no result because `produce` panicked.
#[derive(Debug)]
pub(crate) struct WorkerPanicked;

pub(crate) struct OrderedParallel<T> {
    shared: Arc<Shared<T>>,
    workers: Vec<JoinHandle<()>>,
}

impl<T: Send + 'static> OrderedParallel<T> {
    /// Starts `workers` threads producing items `0..count`. Fails only if a thread cannot be
    /// started; the threads already started are stopped again.
    pub(crate) fn spawn(
        workers: usize,
        count: usize,
        window: usize,
        produce: impl Fn(usize) -> T + Send + Sync + 'static,
    ) -> io::Result<Self> {
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                next_claim: 0,
                next_emit: 0,
                slots: VecDeque::new(),
                cancelled: false,
                failed: false,
            }),
            ready: Condvar::new(),
            space: Condvar::new(),
            count,
            window: window.max(1),
        });
        let produce = Arc::new(produce);
        let mut parallel = Self {
            shared,
            workers: Vec::new(),
        };
        for _ in 0..workers.clamp(1, count.max(1)) {
            let shared = parallel.shared.clone();
            let produce = produce.clone();
            // On failure `parallel` is dropped, which stops the workers started so far.
            let handle = std::thread::Builder::new()
                .name("logq-ordered".into())
                .spawn(move || Self::work(&shared, &*produce))?;
            parallel.workers.push(handle);
        }
        Ok(parallel)
    }

    fn work(shared: &Shared<T>, produce: &(dyn Fn(usize) -> T + Send + Sync)) {
        loop {
            let index = {
                let mut state = shared.lock();
                loop {
                    if state.cancelled || state.failed || state.next_claim == shared.count {
                        return;
                    }
                    if state.next_claim < state.next_emit + shared.window {
                        break;
                    }
                    state = shared
                        .space
                        .wait(state)
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                }
                let index = state.next_claim;
                state.next_claim += 1;
                state.slots.push_back(None);
                index
            };
            let result = catch_unwind(AssertUnwindSafe(|| produce(index)));
            let mut state = shared.lock();
            match result {
                Ok(value) => {
                    // Items are only taken from the front once they are ready, so this item's
                    // slot is still there unless the consumer cancelled.
                    let offset = index - state.next_emit;
                    if let Some(slot) = state.slots.get_mut(offset) {
                        *slot = Some(value);
                    }
                    if offset == 0 {
                        shared.ready.notify_one();
                    }
                }
                Err(_) => {
                    state.failed = true;
                    shared.ready.notify_one();
                    shared.space.notify_all();
                    return;
                }
            }
        }
    }

    /// The next item in index order; `None` after the last one.
    pub(crate) fn next(&mut self) -> Option<Result<T, WorkerPanicked>> {
        let shared = &self.shared;
        let mut state = shared.lock();
        loop {
            if state.failed {
                return Some(Err(WorkerPanicked));
            }
            if state.next_emit == shared.count {
                return None;
            }
            if matches!(state.slots.front(), Some(Some(_))) {
                let value = state.slots.pop_front().flatten().expect("the front slot is ready");
                state.next_emit += 1;
                shared.space.notify_one();
                return Some(Ok(value));
            }
            state = shared
                .ready
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }
}

impl<T> Drop for OrderedParallel<T> {
    fn drop(&mut self) {
        {
            let mut state = self.shared.lock();
            state.cancelled = true;
            state.slots.clear();
        }
        self.shared.space.notify_all();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn items_arrive_in_index_order_for_every_worker_count_and_window() {
        for workers in [1, 2, 7] {
            for window in [1, 2, 16] {
                for count in [0, 1, 5, 200] {
                    let mut parallel = OrderedParallel::spawn(workers, count, window, |index| {
                        // Later items finish first, so ordering is the reorder buffer's doing.
                        if index % 3 == 0 {
                            std::thread::yield_now();
                        }
                        index * 2
                    })
                    .unwrap();
                    let mut items = Vec::new();
                    while let Some(item) = parallel.next() {
                        items.push(item.unwrap());
                    }
                    assert_eq!(items, (0..count).map(|index| index * 2).collect::<Vec<_>>());
                    assert!(parallel.next().is_none());
                }
            }
        }
    }

    #[test]
    fn workers_stay_within_the_window_of_a_slow_consumer() {
        let started = Arc::new(AtomicUsize::new(0));
        let counter = started.clone();
        let mut parallel = OrderedParallel::spawn(4, 1000, 3, move |index| {
            counter.fetch_add(1, Ordering::SeqCst);
            index
        })
        .unwrap();
        for taken in 0..50 {
            assert_eq!(parallel.next().unwrap().unwrap(), taken);
            // Items `0..=taken` were taken, so at most `window` more may have been claimed.
            assert!(started.load(Ordering::SeqCst) <= taken + 1 + 3);
        }
        // Dropping with most of the work unclaimed stops the workers.
        drop(parallel);
        assert!(started.load(Ordering::SeqCst) < 1000);
    }

    #[test]
    fn a_panicking_worker_is_reported_to_the_consumer() {
        let mut parallel = OrderedParallel::spawn(3, 100, 4, |index| {
            assert!(index != 10, "item 10 fails");
            index
        })
        .unwrap();
        let mut taken = 0;
        loop {
            match parallel.next() {
                Some(Ok(index)) => {
                    assert_eq!(index, taken);
                    taken += 1;
                }
                Some(Err(WorkerPanicked)) => break,
                None => panic!("the failure was lost"),
            }
        }
        assert!(taken <= 10);
    }
}
