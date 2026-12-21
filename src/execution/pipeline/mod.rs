//! Unified morsel-driven parallel push pipeline engine (`Source -> [WorkerOp]* -> Sink`).
//!
//! Replaces ad-hoc per-operator parallel builders with composable dynamic work-stealing
//! streaming, worker-local aggregation/distinct, and worker-local bounded top-N pipelines.

pub(crate) mod aggregate_sink;
mod cardinality_tail;
pub(crate) mod chunked;
mod feed;
pub(crate) mod operators;
pub(crate) mod planner;
pub(crate) mod progress;
pub(crate) mod sinks;
pub(crate) mod source;
pub(crate) mod streaming_sink;
pub(crate) mod top_n_sink;

#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::mpsc;
    use std::time::Duration;

    /// How long a test of the workers and their consumer may take. Each is done within a few
    /// seconds on a loaded machine; one whose worker is never woken would wait for ever, and
    /// the whole test run with it.
    pub(crate) const PATIENCE: Duration = Duration::from_secs(120);

    /// Runs `test` on a thread of its own and fails once [`PATIENCE`] has passed: a deadlock is
    /// a failed test with a name, not a test run that never ends.
    pub(crate) fn within_patience<T: Send + 'static>(test: impl FnOnce() -> T + Send + 'static) -> T {
        within(PATIENCE, test)
    }

    fn within<T: Send + 'static>(limit: Duration, test: impl FnOnce() -> T + Send + 'static) -> T {
        let (done, result) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            let _ = done.send(test());
        });
        match result.recv_timeout(limit) {
            Ok(value) => value,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                panic!("not done after {limit:?}: a thread waits for something that does not come")
            }
            // The test failed: fail with what it said.
            Err(mpsc::RecvTimeoutError::Disconnected) => match worker.join() {
                Err(panic) => std::panic::resume_unwind(panic),
                Ok(()) => unreachable!("the test ended without a result"),
            },
        }
    }

    fn message(panic: Box<dyn std::any::Any + Send>) -> String {
        match panic.downcast::<String>() {
            Ok(text) => *text,
            Err(panic) => panic
                .downcast::<&str>()
                .map_or_else(|_| String::new(), |text| text.to_string()),
        }
    }

    #[test]
    fn a_test_that_ends_returns_its_value_and_one_that_fails_fails_the_same() {
        assert_eq!(within_patience(|| 6 * 7), 42);
        let failed = std::panic::catch_unwind(|| within_patience(|| assert_eq!(1 + 1, 3, "sums")));
        let said = message(failed.unwrap_err());
        assert!(said.contains("sums"), "{said}");
    }

    #[test]
    fn a_test_that_does_not_end_fails_at_the_limit() {
        let (release, held) = mpsc::channel::<()>();
        let stuck = std::panic::catch_unwind(|| {
            within(Duration::from_millis(50), move || {
                // Waits until the end of this test, far past the limit.
                let _ = held.recv();
            })
        });
        let said = message(stuck.unwrap_err());
        assert!(said.starts_with("not done after 50ms"), "{said}");
        drop(release);
    }
}
