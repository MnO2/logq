//! Ordered parallel production: worker threads compute `produce(0)`, `produce(1)`, … and the
//! consumer receives the results in index order. Workers run at most `window` items ahead of
//! the consumer, so the results waiting to be taken stay bounded however slow the consumer is.

use crate::execution::pipeline::progress::{MorselWindow, OrderedExchange};
use crate::execution::probe::QueryProbe;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::thread::JoinHandle;

/// A worker produced no result because `produce` panicked.
#[derive(Debug)]
pub(crate) struct WorkerPanicked;

/// Results by index, `None` while an item is being produced.
type ItemExchange<T> = OrderedExchange<Option<Result<T, WorkerPanicked>>>;

pub(crate) struct OrderedParallel<T> {
    exchange: Arc<ItemExchange<T>>,
    workers: Vec<JoinHandle<()>>,
}

impl<T: Send + 'static> OrderedParallel<T> {
    /// Starts `workers` threads of the query of `probe` producing items `0..count`. Fails only if a thread cannot be
    /// started; the threads already started are stopped again.
    pub(crate) fn spawn(
        probe: &QueryProbe,
        workers: usize,
        count: usize,
        window: usize,
        produce: impl Fn(usize) -> T + Send + Sync + 'static,
    ) -> io::Result<Self> {
        let produce = Arc::new(produce);
        let mut parallel = Self {
            exchange: Arc::new(ItemExchange::new(MorselWindow::new(count, window), probe)),
            workers: Vec::new(),
        };
        for _ in 0..workers.clamp(1, count.max(1)) {
            let (exchange, produce) = (parallel.exchange.clone(), produce.clone());
            let guard = exchange.enter();
            // On failure `parallel` is dropped, which stops the workers started so far.
            let handle = std::thread::Builder::new().name("logq-ordered".into()).spawn(move || {
                let worker = guard.on_its_thread();
                while let Some(index) = worker.claim() {
                    let result = catch_unwind(AssertUnwindSafe(|| produce(index))).map_err(|_| WorkerPanicked);
                    let mut slots = exchange.lock();
                    if result.is_err() {
                        exchange.fail(&mut slots, index);
                    }
                    exchange.finish(slots, index, |slot| *slot = Some(result));
                }
            })?;
            parallel.workers.push(handle);
        }
        Ok(parallel)
    }

    /// The next item in index order; `None` after the last one. Nothing comes after a failed one.
    pub(crate) fn next(&mut self) -> Option<Result<T, WorkerPanicked>> {
        let mut slots = self.exchange.lock();
        loop {
            if slots.window.is_past_failure() {
                return Some(Err(WorkerPanicked));
            }
            if slots.window.is_complete() {
                return None;
            }
            if slots.due().is_some_and(|slot| slot.is_some()) {
                return self.exchange.advance(&mut slots).flatten();
            }
            if slots.is_abandoned() {
                return Some(Err(WorkerPanicked));
            }
            slots = self.exchange.wait_for_due(slots);
        }
    }
}

impl<T> Drop for OrderedParallel<T> {
    fn drop(&mut self) {
        drop(self.exchange.cancel());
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
                    let mut parallel =
                        OrderedParallel::spawn(&QueryProbe::default(), workers, count, window, |index| {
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
        let mut parallel = OrderedParallel::spawn(&QueryProbe::default(), 4, 1000, 3, move |index| {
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
        let mut parallel = OrderedParallel::spawn(&QueryProbe::default(), 3, 100, 4, |index| {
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
        assert_eq!(taken, 10, "every item before the failed one arrives");
        assert!(
            matches!(parallel.next(), Some(Err(WorkerPanicked))),
            "and none after it"
        );
    }
}
