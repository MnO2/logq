//! Adaptive high-cardinality deferral tail ([`HighCardinalityTail`]) and hash-sample repeat
//! estimator ([`RepeatProbe`]) for chunked parallel aggregation.

use crate::execution::batch_groupby::PartialAggregateState;
use crate::execution::types::StreamResult;

/// The chunk states of a stream source (`ChunkedStream`) arrive one after another, and the
/// consumer merges each into the states before it, so that grouping keys that recur in many
/// chunks are held once. When the keys are mostly new in a chunk (high cardinality), those
/// serial merges are the whole cost and save no memory; the states that follow are then kept
/// as they are and merged at the end by the partitioned parallel merge
/// (`PartialAggregateState::finish_merged_with_top_n`), in chunk order, which gives the same
/// groups, values and order. A sample of the held groups' hashes ([`RepeatProbe`]) tells which
/// share of each new chunk's groups were held already; as soon as one chunk repeats more than
/// half of its groups, the keys do recur, and the held states are merged serially again, so
/// the tail never holds much more than one chunk of repeated groups.
pub(super) struct HighCardinalityTail {
    /// Whether the tail may start (no memory budget, several workers).
    enabled: bool,
    /// Whether this query includes any `COUNT/SUM/AVG(DISTINCT)` aggregate (avoids scanning
    /// every group's accumulators on every chunk merge when no distinct aggregate exists).
    has_distinct: bool,
    /// Whether chunk states now go to the tail.
    active: bool,
    /// True when the tail was triggered by high-cardinality `CountDistinct`/`SumDistinct` sets
    /// rather than outer grouping keys, so repeat-rate probing samples distinct key hashes.
    distinct_mode: bool,
    pub(super) states: Vec<PartialAggregateState>,
    probe: RepeatProbe,
}

/// A chunk state must hold at least this many groups (or distinct elements) for the tail to start.
const TAIL_MIN_STATE_GROUPS: usize = 4096;

impl HighCardinalityTail {
    pub(super) fn new(enabled: bool, has_distinct: bool) -> Self {
        Self {
            enabled,
            has_distinct,
            active: false,
            distinct_mode: false,
            states: Vec::new(),
            probe: RepeatProbe::default(),
        }
    }

    /// Merge `state`, the next chunk's, into `merged`, or keep it in the tail.
    pub(super) fn take(
        &mut self,
        merged: &mut PartialAggregateState,
        state: PartialAggregateState,
    ) -> StreamResult<()> {
        if self.active {
            let repeated = if self.distinct_mode {
                let mut probe_sampled = 0usize;
                let mut probe_repeated = 0usize;
                state.for_each_distinct_hash(|hash| {
                    self.probe.record_hash(hash, &mut probe_sampled, &mut probe_repeated);
                });
                RepeatProbe::share(probe_sampled, probe_repeated)
            } else {
                self.probe.repeated_share(state.group_hashes())
            };
            self.states.push(state);
            if repeated.is_some_and(|share| share > 0.5) {
                for state in self.states.drain(..) {
                    merged.merge(state)?;
                }
                self.active = false;
                self.distinct_mode = false;
                self.enabled = false;
                self.probe = RepeatProbe::default();
            }
            return Ok(());
        }
        if !self.enabled {
            return merged.merge(state);
        }
        let incoming = state.len();
        let before = merged.len();
        let (incoming_distinct, before_distinct) = if self.has_distinct {
            (state.distinct_elem_count(), merged.distinct_elem_count())
        } else {
            (0, 0)
        };
        merged.merge(state)?;
        // A chunk whose groups or distinct sets were mostly new: keys hardly recur.
        if incoming >= TAIL_MIN_STATE_GROUPS && (merged.len() - before).saturating_mul(2) > incoming {
            self.active = true;
            self.distinct_mode = false;
            self.probe.repeated_share(merged.group_hashes());
        } else if self.has_distinct
            && incoming_distinct >= TAIL_MIN_STATE_GROUPS
            && merged
                .distinct_elem_count()
                .saturating_sub(before_distinct)
                .saturating_mul(2)
                > incoming_distinct
        {
            self.active = true;
            self.distinct_mode = true;
            let mut s = 0;
            let mut r = 0;
            merged.for_each_distinct_hash(|hash| {
                self.probe.record_hash(hash, &mut s, &mut r);
            });
        }
        Ok(())
    }

    pub(super) fn disable(&mut self) {
        self.active = false;
        self.distinct_mode = false;
        self.enabled = false;
    }
}

/// The exact set of a 1-in-64 sample of group key hashes (picked by hash bits, so a key is
/// sampled in every chunk or in none): the share of a chunk's sampled groups already in the set
/// estimates the share of its groups seen in earlier chunks.
#[derive(Default)]
struct RepeatProbe {
    seen: hashbrown::HashSet<u64>,
}

impl RepeatProbe {
    const SAMPLE_BITS: u32 = 6;
    /// Fewer sampled groups than this make no estimate.
    const MIN_SAMPLE: usize = 32;

    #[inline]
    fn record_hash(&mut self, hash: u64, sampled: &mut usize, repeated: &mut usize) {
        let mask = (1u64 << Self::SAMPLE_BITS) - 1;
        if (hash >> 40) & mask == 0 {
            *sampled += 1;
            if !self.seen.insert(hash) {
                *repeated += 1;
            }
        }
    }

    #[inline]
    fn share(sampled: usize, repeated: usize) -> Option<f64> {
        (sampled >= Self::MIN_SAMPLE).then(|| repeated as f64 / sampled as f64)
    }

    /// Record `hashes` and return the share of the sampled ones that were recorded before.
    fn repeated_share(&mut self, hashes: &[u64]) -> Option<f64> {
        let (mut sampled, mut repeated) = (0usize, 0usize);
        for &hash in hashes {
            self.record_hash(hash, &mut sampled, &mut repeated);
        }
        Self::share(sampled, repeated)
    }
}

#[cfg(test)]
mod probe_tests {
    use super::{HighCardinalityTail, RepeatProbe};
    use crate::common::types::{Value, Variables};
    use crate::execution::batch::PrecomputedBatchStream;
    use crate::execution::batch::{BatchSchema, BatchToRowAdapter, ColumnBatch, ColumnType, TypedColumn};
    use crate::execution::batch_groupby::{BatchGroupByOperator, GroupConsumeResult, PartialAggregateState};
    use crate::execution::types::{
        Aggregate, CountAggregate, CountDistinctAggregate, Expression, Named, NamedAggregate,
    };
    use crate::functions::register_all;
    use crate::simd::bitmap::Bitmap;
    use crate::simd::padded_vec::PaddedVec;
    use crate::simd::selection::SelectionVector;
    use crate::syntax::ast::{PathExpr, PathSegment};
    use std::sync::Arc;

    fn mix(mut x: u64) -> u64 {
        x ^= x >> 33;
        x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
        x ^= x >> 33;
        x = x.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        x ^ (x >> 33)
    }

    fn path(name: &str) -> PathExpr {
        PathExpr::new(vec![PathSegment::AttrName(name.to_string())])
    }

    fn run_chunk(
        batch: ColumnBatch,
        schema: BatchSchema,
        keys: Vec<PathExpr>,
        aggs: Vec<NamedAggregate>,
    ) -> PartialAggregateState {
        let registry = Arc::new(register_all().unwrap());
        let stream = Box::new(PrecomputedBatchStream::new(vec![batch], schema));
        match BatchGroupByOperator::new(stream, keys, aggs, Variables::default(), registry)
            .consume_partial_or_spill(None, None)
            .unwrap()
        {
            GroupConsumeResult::InMemory(state) => *state,
            GroupConsumeResult::Spilled(_) | GroupConsumeResult::UngroupedBatch(_) => {
                unreachable!("unlimited memory never spills")
            }
        }
    }

    #[test]
    fn the_probe_tells_new_chunks_from_repeated_ones() {
        let mut probe = RepeatProbe::default();
        let chunk = |range: std::ops::Range<u64>| range.map(mix).collect::<Vec<_>>();
        probe.repeated_share(&chunk(0..20_000));
        let fresh = probe.repeated_share(&chunk(20_000..40_000)).unwrap();
        assert!(fresh < 0.05, "{fresh}");
        let again = probe.repeated_share(&chunk(5_000..25_000)).unwrap();
        assert!(again > 0.9, "{again}");
        // Too few sampled groups to judge.
        assert_eq!(RepeatProbe::default().repeated_share(&chunk(0..100)), None);
    }

    #[test]
    fn high_cardinality_tail_activates_on_new_groups_and_falls_back_on_repeats() {
        let schema = BatchSchema {
            names: vec!["k".to_string()],
            types: vec![ColumnType::Int64],
        };
        let keys = vec![path("k")];
        let aggs = vec![NamedAggregate::new(
            Aggregate::Count(CountAggregate::new(), Named::Star),
            Some("n".to_string()),
        )];
        let make_chunk = |range: std::ops::Range<i64>| -> PartialAggregateState {
            let values: Vec<i64> = range.collect();
            let len = values.len();
            let batch = ColumnBatch {
                columns: vec![TypedColumn::Int64 {
                    data: PaddedVec::from_vec(values),
                    null: Bitmap::all_set(len),
                    missing: Bitmap::all_set(len),
                }],
                names: vec!["k".to_string()],
                selection: SelectionVector::All,
                len,
            };
            run_chunk(batch, schema.clone(), keys.clone(), aggs.clone())
        };

        let mut merged = make_chunk(0..5_000);
        let mut tail = HighCardinalityTail::new(true, false);
        assert!(!tail.active);

        // Mostly brand-new keys -> activates tail mode.
        tail.take(&mut merged, make_chunk(5_000..10_000)).unwrap();
        assert!(tail.active);
        assert!(!tail.distinct_mode);
        assert!(tail.states.is_empty());

        // Another fresh chunk stays deferred in `tail.states`.
        tail.take(&mut merged, make_chunk(10_000..15_000)).unwrap();
        assert!(tail.active);
        assert_eq!(tail.states.len(), 1);

        // Repeating > 50% of keys triggers fallback: drains tail serially into `merged` and disables tail.
        tail.take(&mut merged, make_chunk(0..5_000)).unwrap();
        assert!(!tail.active);
        assert!(!tail.enabled);
        assert!(tail.states.is_empty());
        assert_eq!(merged.len(), 15_000);

        let batches = PartialAggregateState::finish_merged(vec![merged], 1, usize::MAX).unwrap();
        let (batch, _) = &batches[0];
        assert_eq!(batch.len, 15_000);
        assert_eq!(BatchToRowAdapter::extract_value(&batch.columns[1], 0), Value::Int(2));
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[1], 5_000),
            Value::Int(1)
        );
    }

    #[test]
    fn high_cardinality_tail_activates_in_distinct_mode_and_falls_back_on_repeats() {
        let schema = BatchSchema {
            names: vec!["k".to_string(), "v".to_string()],
            types: vec![ColumnType::Int64, ColumnType::Int64],
        };
        let keys = vec![path("k")];
        let aggs = vec![
            NamedAggregate::new(
                Aggregate::Count(CountAggregate::new(), Named::Star),
                Some("n".to_string()),
            ),
            NamedAggregate::new(
                Aggregate::CountDistinct(
                    CountDistinctAggregate::new(),
                    Named::Expression(Expression::Variable(path("v")), Some("v".to_string())),
                ),
                Some("cd".to_string()),
            ),
        ];
        let make_chunk = |range: std::ops::Range<i64>| -> PartialAggregateState {
            let vals: Vec<i64> = range.collect();
            let keys_col: Vec<i64> = vals.iter().map(|v| v % 2).collect();
            let len = vals.len();
            let batch = ColumnBatch {
                columns: vec![
                    TypedColumn::Int64 {
                        data: PaddedVec::from_vec(keys_col),
                        null: Bitmap::all_set(len),
                        missing: Bitmap::all_set(len),
                    },
                    TypedColumn::Int64 {
                        data: PaddedVec::from_vec(vals),
                        null: Bitmap::all_set(len),
                        missing: Bitmap::all_set(len),
                    },
                ],
                names: vec!["k".to_string(), "v".to_string()],
                selection: SelectionVector::All,
                len,
            };
            run_chunk(batch, schema.clone(), keys.clone(), aggs.clone())
        };

        let mut merged = make_chunk(0..5_000);
        let mut tail = HighCardinalityTail::new(true, true);

        // Low outer group count (2), high distinct-element growth -> activates `distinct_mode`.
        tail.take(&mut merged, make_chunk(5_000..10_000)).unwrap();
        assert!(tail.active);
        assert!(tail.distinct_mode);

        // Fresh distinct chunk stays deferred.
        tail.take(&mut merged, make_chunk(10_000..15_000)).unwrap();
        assert!(tail.active);
        assert_eq!(tail.states.len(), 1);

        // Repeating > 50% distinct elements drains back into `merged` with exact counts.
        tail.take(&mut merged, make_chunk(0..5_000)).unwrap();
        assert!(!tail.active);
        assert!(!tail.enabled);
        assert!(tail.states.is_empty());

        let batches = PartialAggregateState::finish_merged(vec![merged], 1, usize::MAX).unwrap();
        let (batch, _) = &batches[0];
        assert_eq!(batch.len, 2);
        // Each of the 2 groups saw 10_000 total rows and 7_500 distinct values.
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[1], 0),
            Value::Int(10_000)
        );
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[2], 0),
            Value::Int(7_500)
        );
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[1], 1),
            Value::Int(10_000)
        );
        assert_eq!(
            BatchToRowAdapter::extract_value(&batch.columns[2], 1),
            Value::Int(7_500)
        );
    }
}
