//! What one query does with the resources that it shares with others, as a test sees it: the
//! temporary files that it makes, each write and read of them, each charge to `--max-memory`, its
//! threads and their waits. A test can also have one of these fail, once.
//!
//! A [`QueryProbe`] belongs to one query. It travels with the query's `MemoryTracker`, which every
//! operator and every thread of the query has anyway, so queries that run at the same time see
//! nothing of each other, and it does not matter on which thread something happens. Nothing here is
//! global.
//!
//! A normal build has none of this. There [`QueryProbe`] and its guards are empty, their methods do
//! nothing (`off.rs`), and no option and no environment variable of `logq` leads here. Tests and
//! builds with `bench-internals` get `on.rs`, which does nothing either unless a test hands a
//! recorder to the query (`app/fault_probe.rs`).
//!
//! **Where a fault is put in.** A transfer fails in the single system call (`read_at`, `write_at`),
//! below the loop that repeats short and interrupted ones. On Unix this loop is the standard
//! library's, the same that a normal build runs. A charge is refused where the tracker would raise
//! its total. Giving memory back cannot fail, so nothing can make it fail here.

#[cfg(not(any(test, feature = "bench-internals")))]
mod off;
#[cfg(any(test, feature = "bench-internals"))]
mod on;
#[cfg(any(test, feature = "bench-internals"))]
mod site;

#[cfg(not(any(test, feature = "bench-internals")))]
pub(crate) use off::{FileProbe, QueryProbe, ThreadProbe};
#[cfg(any(test, feature = "bench-internals"))]
pub(crate) use on::{Action, End, Event, Fault, FileProbe, Kind, QueryProbe, Recorder, Tally, ThreadProbe, What, Work};

/// Whose bytes a part of a temporary file holds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(test, feature = "bench-internals"),
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "lowercase")
)]
pub(crate) enum Place {
    /// The file has one owner.
    #[default]
    Whole,
    /// A hash partition.
    Partition(usize),
    /// A sorted run.
    Run(usize),
}

/// What one transfer of a temporary file moves.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(test, feature = "bench-internals"),
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "lowercase")
)]
pub(crate) enum Part {
    Header,
    Payload,
    /// A piece of a segment that is copied as it is.
    Copy,
}

/// What a thread of a parallel scan works on. Events of one lane have an order of their own, which
/// does not depend on what other threads do meanwhile.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(
    any(test, feature = "bench-internals"),
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "lowercase")
)]
pub(crate) enum Lane {
    /// The output of a morsel, on a worker.
    Morsel(usize),
    /// A chunk that the framer cuts.
    Chunk(usize),
}

/// What a thread waits for (the table in `pipeline/progress.rs`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(
    any(test, feature = "bench-internals"),
    derive(serde::Serialize),
    serde(rename_all = "lowercase")
)]
pub(crate) enum Wait {
    /// A worker, for its morsel inside the window.
    Window,
    /// A worker, for a chunk of the framer.
    Chunk,
    /// A worker, for memory for its batch.
    Room,
    /// A worker, for a place in its slot's queue.
    Queue,
    /// The consumer, for output of the due morsel.
    Due,
    /// The framer, for memory for its chunk.
    Memory,
    /// The framer, for a place in the channel.
    Send,
    /// The framer, for its input. If the input is a pipe, only its writer ends this wait.
    Input,
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
