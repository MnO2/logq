//! Morsel-driven parallel pipeline sinks:
//! - [`MorselStreamingStream`]: dynamic work-stealing streaming with bounded ordered reorder.
//! - [`MorselAggregateStream`]: worker-local partial aggregation / DISTINCT with ordered
//!   or partitioned merge, external spill, and optional top-N pruning.
//! - [`MorselTopNStream`]: one bounded top-N heap per worker across its morsels, merged by
//!   `(keys, position)`.

pub(crate) use super::aggregate_sink::MorselAggregateStream;
pub(crate) use super::streaming_sink::MorselStreamingStream;
pub(crate) use super::top_n_sink::MorselTopNStream;
