//! Fused Top-N pruning during `GROUP BY` finalization (`topN_partitioned_groupAcc`).

use super::column_builder::TypedColumnBuilder;
use super::key_store::{GroupKeyStore, push_key_typed};
use super::merge::{
    PartitionIndex, PartitionMerge, UNMERGED, merge_partition, normalize_partition_key_mode, partition_of, run_parallel,
};
use super::state::PartialAggregateState;
use super::{compare_group_sort_col, materialize_group_record, records_to_batch};
use crate::common::types::Value;
use crate::execution::batch::{ColumnBatch, TypedColumn};
use crate::execution::memory::{MemoryReservation, estimate_batch};
use crate::execution::prefix_sort::BoundedTopN;
use crate::execution::stream::Record;
use crate::execution::types::Ordering;
use crate::execution::types::{AccumulatorState, StreamError, StreamResult};
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVec;
use crate::simd::selection::SelectionVector;
use crate::syntax::ast::{PathExpr, PathSegment};

/// With an `ORDER BY … LIMIT` consumer directly above, prune each merged GROUP BY output
/// batch to the first `limit` rows of the batch's own stable sort, in parallel
/// ([`PartialAggregateState::finish_merged_with_top_n`], the pipeline's aggregate sink).
pub(crate) struct TopNPruneSpec {
    pub(crate) sort_columns: Vec<PathExpr>,
    pub(crate) orderings: Vec<crate::execution::types::Ordering>,
    pub(crate) limit: usize,
}

impl PartialAggregateState {
    /// Resolve `spec` to output column indices when every sort key is a simple column name
    /// and every accumulator supports zero-alloc borrowed comparison & immutable finalization.
    pub(super) fn resolve_fused_top_n(&self, spec: &TopNPruneSpec) -> Option<Vec<Option<usize>>> {
        if !spec
            .sort_columns
            .iter()
            .all(|path| matches!(path.path_segments.as_slice(), [PathSegment::AttrName(_)]))
        {
            return None;
        }
        if !self.accumulators.is_empty()
            && !self.accumulators[..self.stride]
                .iter()
                .all(AccumulatorState::supports_borrowed_compare)
        {
            return None;
        }
        Some(
            spec.sort_columns
                .iter()
                .map(|path| match path.path_segments.first() {
                    Some(PathSegment::AttrName(name)) => self.names.iter().rposition(|column| column == name),
                    _ => None,
                })
                .collect(),
        )
    }

    /// Fused single-state finalization + zero-allocation lazy Top-N pruning.
    pub(super) fn finish_top_n(
        mut self,
        spec: &TopNPruneSpec,
        sort_cols: &[Option<usize>],
    ) -> StreamResult<Option<(ColumnBatch, MemoryReservation)>> {
        let len = self.len();
        if len == 0 {
            return Ok(None);
        }
        let stride = self.stride;
        let key_columns = self.key_columns;
        let tracker = self.reservation.tracker();
        let mut top_n = BoundedTopN::new(spec.limit, spec.sort_columns.clone(), spec.orderings.clone());
        let mut top_n_charge = MemoryReservation::new(tracker.clone());
        let track_memory = top_n_charge.is_enabled();
        match &self.key_store {
            GroupKeyStore::Empty => unreachable!("len > 0"),
            GroupKeyStore::Int64(vals) => {
                for (group, &val) in vals.iter().enumerate() {
                    let accumulators = &self.accumulators[group * stride..(group + 1) * stride];
                    for accumulator in accumulators {
                        accumulator.validate_finalize()?;
                    }
                    let admitted = top_n.try_push_lazy_with(
                        |sort_idx, other, ord| {
                            compare_int64_sort_col(sort_cols[sort_idx], val, accumulators, other, ord)
                        },
                        || materialize_single_key_record(&self.names, Value::Int(val), accumulators),
                    )?;
                    if track_memory && admitted {
                        top_n_charge.resize(top_n.estimated_bytes())?;
                    }
                }
            }
            GroupKeyStore::Utf8 { data, ends } => {
                let mut start = 0usize;
                for (group, &end) in ends.iter().enumerate() {
                    let slice = &data[start..end];
                    start = end;
                    let text = std::str::from_utf8(slice)
                        .map_err(|_| StreamError::General("corrupt UTF-8 GROUP BY key".into()))?;
                    let accumulators = &self.accumulators[group * stride..(group + 1) * stride];
                    for accumulator in accumulators {
                        accumulator.validate_finalize()?;
                    }
                    let admitted = top_n.try_push_lazy_with(
                        |sort_idx, other, ord| {
                            compare_utf8_sort_col(sort_cols[sort_idx], text, accumulators, other, ord)
                        },
                        || materialize_single_key_record(&self.names, Value::String(text.into()), accumulators),
                    )?;
                    if track_memory && admitted {
                        top_n_charge.resize(top_n.estimated_bytes())?;
                    }
                }
            }
            GroupKeyStore::Bytes { keys, key_ends } => {
                let mut exact = std::mem::take(&mut self.exact_keys).into_iter().peekable();
                let mut start = 0;
                for (group, &end) in key_ends.iter().enumerate() {
                    let key = &keys[start..end];
                    start = end;
                    let exact_values = exact.next_if(|(index, _)| *index == group).map(|(_, values)| values);
                    let accumulators = &self.accumulators[group * stride..(group + 1) * stride];
                    for accumulator in accumulators {
                        accumulator.validate_finalize()?;
                    }
                    let exact_ref = exact_values.as_deref();
                    let admitted = top_n.try_push_lazy_with(
                        |sort_idx, other, ord| {
                            compare_group_sort_col(
                                sort_cols[sort_idx],
                                key_columns,
                                key,
                                exact_ref,
                                accumulators,
                                other,
                                ord,
                            )
                        },
                        || materialize_group_record(&self.names, key_columns, key, exact_ref, accumulators),
                    )?;
                    if track_memory && admitted {
                        top_n_charge.resize(top_n.estimated_bytes())?;
                    }
                }
            }
        }
        let Some(batch) = records_to_batch(&self.names, top_n.finish()) else {
            return Ok(None);
        };
        let mut reservation = MemoryReservation::new(tracker);
        if reservation.is_enabled() {
            reservation.add(estimate_batch(&batch))?;
        }
        drop(top_n_charge);
        Ok(Some((batch, reservation)))
    }

    /// The partitioned merge, as `groupAcc_chunks_partitioned` in `lean/Logq/GroupMerge.lean`
    /// models it. Every key belongs to a partition chosen by bits of its stored hash. Each
    /// partition, in parallel, merges its groups of every chunk state in task order: the first
    /// group of a key becomes its owner and stays where it is, and only an owner whose key
    /// recurs gets a merged copy of its accumulators (`merge_partition`). Then each chunk
    /// state, in parallel, emits its owners in its own group order, which in task order is the
    /// order of first occurrence (`finish_segment`), optionally fused with per-segment Top-N
    /// pruning (`topN_partitioned_groupAcc`).
    pub(super) fn finish_partitioned_with_top_n(
        mut states: Vec<Self>,
        threads: usize,
        top_n: Option<(&TopNPruneSpec, &[Option<usize>])>,
    ) -> StreamResult<Vec<(ColumnBatch, MemoryReservation)>> {
        let mode = normalize_partition_key_mode(&mut states);
        let tracker = states[0].reservation.tracker();
        let partitions = threads.saturating_mul(4);
        let mut index_charge = MemoryReservation::new(tracker.clone());
        if index_charge.is_enabled() {
            let groups: usize = states.iter().map(Self::len).sum();
            index_charge.add((groups + states.len() * (partitions + 1)) * size_of::<u32>())?;
        }
        let indexes = run_parallel(threads, (0..states.len()).collect(), |_, task| {
            Ok(PartitionIndex::new(&states[task].hashes, partitions))
        })?;
        let merges = run_parallel(threads, (0..partitions).collect(), |_, partition| {
            merge_partition(&states, &indexes, partition, mode, &tracker)
        })?;
        drop(indexes);
        drop(index_charge);
        let segments = run_parallel(threads, states, |task, state| match top_n {
            Some((spec, sort_cols)) => state.finish_segment_top_n(task, &merges, spec, sort_cols),
            None => state.finish_segment(task, &merges),
        })?;
        // Dropping `merges` frees potentially millions of `AccumulatorState` slots across partitions;
        // do it in parallel instead of serially on the calling thread.
        if merges.iter().any(|m| !m.merged.is_empty() || m.owners.len() >= 16_384) {
            let _ = run_parallel(threads, merges, |_, m| {
                drop(m);
                Ok(())
            });
        }
        Ok(segments.into_iter().flatten().collect())
    }

    /// Fused segment finalization + zero-allocation lazy Top-N pruning (`topN_partitioned_groupAcc`
    /// in `lean/Logq/GroupMerge.lean`). Streams `self.key_store` and `self.accumulators` sequentially
    /// in group order, compares against the cached worst heap key with zero heap allocations on
    /// rejected rows, and materializes only the few groups admitted into the bounded heap.
    pub(super) fn finish_segment_top_n(
        mut self,
        task: usize,
        merges: &[PartitionMerge],
        spec: &TopNPruneSpec,
        sort_cols: &[Option<usize>],
    ) -> StreamResult<Option<(ColumnBatch, MemoryReservation)>> {
        let mut owners: Vec<_> = merges
            .iter()
            .map(|merge| merge.owners_of(task).iter().peekable())
            .collect();
        let len: usize = owners.iter().map(|owners| owners.len()).sum();
        if len == 0 {
            return Ok(None);
        }
        if len <= spec.limit {
            drop(owners);
            return self.finish_segment(task, merges);
        }
        let stride = self.stride;
        let key_columns = self.key_columns;
        let tracker = self.reservation.tracker();
        let mut top_n = BoundedTopN::new(spec.limit, spec.sort_columns.clone(), spec.orderings.clone());
        let mut top_n_charge = MemoryReservation::new(tracker.clone());
        let track_memory = top_n_charge.is_enabled();
        match &self.key_store {
            GroupKeyStore::Empty => unreachable!("len > 0"),
            GroupKeyStore::Int64(vals) => {
                for (group, (&hash, &val)) in self.hashes.iter().zip(vals).enumerate() {
                    let partition = partition_of(hash, merges.len());
                    let Some(&owner) = owners[partition].next_if(|owner| owner.group as usize == group) else {
                        continue;
                    };
                    let accumulators: &[AccumulatorState] = if owner.merged == UNMERGED {
                        &self.accumulators[group * stride..(group + 1) * stride]
                    } else {
                        let merged = owner.merged as usize;
                        &merges[partition].merged[merged * stride..(merged + 1) * stride]
                    };
                    for accumulator in accumulators {
                        accumulator.validate_finalize()?;
                    }
                    let admitted = top_n.try_push_lazy_with(
                        |sort_idx, other, ord| {
                            compare_int64_sort_col(sort_cols[sort_idx], val, accumulators, other, ord)
                        },
                        || materialize_single_key_record(&self.names, Value::Int(val), accumulators),
                    )?;
                    if track_memory && admitted {
                        top_n_charge.resize(top_n.estimated_bytes())?;
                    }
                }
            }
            GroupKeyStore::Utf8 { data, ends } => {
                let mut start = 0usize;
                for (group, (&hash, &end)) in self.hashes.iter().zip(ends).enumerate() {
                    let slice = &data[start..end];
                    start = end;
                    let partition = partition_of(hash, merges.len());
                    let Some(&owner) = owners[partition].next_if(|owner| owner.group as usize == group) else {
                        continue;
                    };
                    let text = std::str::from_utf8(slice)
                        .map_err(|_| StreamError::General("corrupt UTF-8 GROUP BY key".into()))?;
                    let accumulators: &[AccumulatorState] = if owner.merged == UNMERGED {
                        &self.accumulators[group * stride..(group + 1) * stride]
                    } else {
                        let merged = owner.merged as usize;
                        &merges[partition].merged[merged * stride..(merged + 1) * stride]
                    };
                    for accumulator in accumulators {
                        accumulator.validate_finalize()?;
                    }
                    let admitted = top_n.try_push_lazy_with(
                        |sort_idx, other, ord| {
                            compare_utf8_sort_col(sort_cols[sort_idx], text, accumulators, other, ord)
                        },
                        || materialize_single_key_record(&self.names, Value::String(text.into()), accumulators),
                    )?;
                    if track_memory && admitted {
                        top_n_charge.resize(top_n.estimated_bytes())?;
                    }
                }
            }
            GroupKeyStore::Bytes { keys, key_ends } => {
                let mut exact = std::mem::take(&mut self.exact_keys).into_iter().peekable();
                let mut start = 0;
                for (group, (&hash, &end)) in self.hashes.iter().zip(key_ends).enumerate() {
                    let key = &keys[start..end];
                    start = end;
                    let exact_values = exact.next_if(|(index, _)| *index == group).map(|(_, values)| values);
                    let partition = partition_of(hash, merges.len());
                    let Some(&owner) = owners[partition].next_if(|owner| owner.group as usize == group) else {
                        continue;
                    };
                    let accumulators: &[AccumulatorState] = if owner.merged == UNMERGED {
                        &self.accumulators[group * stride..(group + 1) * stride]
                    } else {
                        let merged = owner.merged as usize;
                        &merges[partition].merged[merged * stride..(merged + 1) * stride]
                    };
                    for accumulator in accumulators {
                        accumulator.validate_finalize()?;
                    }
                    let exact_ref = exact_values.as_deref();
                    let admitted = top_n.try_push_lazy_with(
                        |sort_idx, other, ord| {
                            compare_group_sort_col(
                                sort_cols[sort_idx],
                                key_columns,
                                key,
                                exact_ref,
                                accumulators,
                                other,
                                ord,
                            )
                        },
                        || materialize_group_record(&self.names, key_columns, key, exact_ref, accumulators),
                    )?;
                    if track_memory && admitted {
                        top_n_charge.resize(top_n.estimated_bytes())?;
                    }
                }
            }
        }
        debug_assert!(owners.iter_mut().all(|owners| owners.next().is_none()));
        let Some(batch) = records_to_batch(&self.names, top_n.finish()) else {
            return Ok(None);
        };
        let mut reservation = MemoryReservation::new(tracker);
        if reservation.is_enabled() {
            reservation.add(estimate_batch(&batch))?;
        }
        drop(top_n_charge);
        Ok(Some((batch, reservation)))
    }

    /// This chunk state's share of the partitioned output: its groups that own their key, in
    /// group order, with the merged accumulators of the owners whose key recurs.
    pub(super) fn finish_segment(
        mut self,
        task: usize,
        merges: &[PartitionMerge],
    ) -> StreamResult<Option<(ColumnBatch, MemoryReservation)>> {
        // The owners of this task in each partition, in group order.
        let mut owners: Vec<_> = merges
            .iter()
            .map(|merge| merge.owners_of(task).iter().peekable())
            .collect();
        let len: usize = owners.iter().map(|owners| owners.len()).sum();
        if len == 0 {
            return Ok(None);
        }
        let stride = self.stride;
        let mut agg_builders: Vec<TypedColumnBuilder> =
            (0..stride).map(|_| TypedColumnBuilder::with_capacity(len)).collect();
        let mut output_columns: Vec<TypedColumn> = Vec::with_capacity(self.names.len());

        let key_store = std::mem::replace(&mut self.key_store, GroupKeyStore::Empty);
        match key_store {
            GroupKeyStore::Empty => unreachable!("len > 0"),
            GroupKeyStore::Int64(vals) => {
                let mut out_keys = Vec::with_capacity(len);
                for (group, (&hash, &val)) in self.hashes.iter().zip(&vals).enumerate() {
                    let partition = partition_of(hash, merges.len());
                    let Some(&owner) = owners[partition].next_if(|owner| owner.group as usize == group) else {
                        continue;
                    };
                    out_keys.push(val);
                    push_segment_accumulators(
                        &mut agg_builders,
                        &mut self.accumulators,
                        &merges[partition].merged,
                        group,
                        owner.merged,
                        stride,
                    )?;
                }
                output_columns.push(TypedColumn::Int64 {
                    data: PaddedVec::from_vec(out_keys),
                    null: Bitmap::all_set(len),
                    missing: Bitmap::all_set(len),
                });
            }
            GroupKeyStore::Utf8 { data, ends } => {
                let mut kb = TypedColumnBuilder::with_capacity(len);
                let mut start = 0usize;
                for (group, (&hash, &end)) in self.hashes.iter().zip(&ends).enumerate() {
                    let slice = &data[start..end];
                    start = end;
                    let partition = partition_of(hash, merges.len());
                    let Some(&owner) = owners[partition].next_if(|owner| owner.group as usize == group) else {
                        continue;
                    };
                    kb.push_utf8(slice);
                    push_segment_accumulators(
                        &mut agg_builders,
                        &mut self.accumulators,
                        &merges[partition].merged,
                        group,
                        owner.merged,
                        stride,
                    )?;
                }
                output_columns.push(kb.finish());
            }
            GroupKeyStore::Bytes { keys, key_ends } => {
                let mut key_builders: Vec<TypedColumnBuilder> = (0..self.key_columns)
                    .map(|_| TypedColumnBuilder::with_capacity(len))
                    .collect();
                let mut exact = std::mem::take(&mut self.exact_keys).into_iter().peekable();
                let mut start = 0;
                for (group, (&hash, &end)) in self.hashes.iter().zip(&key_ends).enumerate() {
                    let key = &keys[start..end];
                    start = end;
                    let exact_values = exact.next_if(|(index, _)| *index == group).map(|(_, values)| values);
                    let partition = partition_of(hash, merges.len());
                    let Some(&owner) = owners[partition].next_if(|owner| owner.group as usize == group) else {
                        // A later occurrence of a key that an earlier task owns.
                        continue;
                    };
                    push_key_typed(&mut key_builders, key, exact_values)?;
                    push_segment_accumulators(
                        &mut agg_builders,
                        &mut self.accumulators,
                        &merges[partition].merged,
                        group,
                        owner.merged,
                        stride,
                    )?;
                }
                output_columns.extend(key_builders.into_iter().map(TypedColumnBuilder::finish));
            }
        }
        debug_assert!(owners.iter_mut().all(|owners| owners.next().is_none()));
        output_columns.extend(agg_builders.into_iter().map(TypedColumnBuilder::finish));
        let batch = ColumnBatch {
            columns: output_columns,
            names: self.names.clone(),
            selection: SelectionVector::All,
            len,
        };
        // Charge the output while this state's charge is still held; dropping the state
        // releases its charge.
        let mut reservation = MemoryReservation::new(self.reservation.tracker());
        if reservation.is_enabled() {
            reservation.add(estimate_batch(&batch))?;
        }
        Ok(Some((batch, reservation)))
    }
}

#[inline]
fn push_segment_accumulators(
    agg_builders: &mut [TypedColumnBuilder],
    local_accs: &mut [AccumulatorState],
    merged_accs: &[AccumulatorState],
    group: usize,
    owner_merged: u32,
    stride: usize,
) -> StreamResult<()> {
    if owner_merged == UNMERGED {
        let accumulators = &mut local_accs[group * stride..(group + 1) * stride];
        for (builder, accumulator) in agg_builders.iter_mut().zip(accumulators) {
            builder.push_accumulator(accumulator)?;
        }
    } else {
        let merged = owner_merged as usize;
        let accumulators = &merged_accs[merged * stride..(merged + 1) * stride];
        for (builder, accumulator) in agg_builders.iter_mut().zip(accumulators) {
            builder.push_accumulator_immutable(accumulator)?;
        }
    }
    Ok(())
}

#[inline]
fn compare_int64_sort_col(
    col_idx: Option<usize>,
    key_val: i64,
    accumulators: &[AccumulatorState],
    other: &Value,
    ordering: Ordering,
) -> StreamResult<std::cmp::Ordering> {
    use crate::execution::prefix_sort::compare_values_ordered;
    let Some(col) = col_idx else {
        return Ok(compare_values_ordered(&Value::Missing, other, ordering));
    };
    if col == 0 {
        Ok(compare_values_ordered(&Value::Int(key_val), other, ordering))
    } else {
        Ok(accumulators[col - 1].compare_finalized(other, ordering)?)
    }
}

#[inline]
fn compare_utf8_sort_col(
    col_idx: Option<usize>,
    key_text: &str,
    accumulators: &[AccumulatorState],
    other: &Value,
    ordering: Ordering,
) -> StreamResult<std::cmp::Ordering> {
    use crate::execution::prefix_sort::{compare_value_with_str_ordered, compare_values_ordered};
    let Some(col) = col_idx else {
        return Ok(compare_values_ordered(&Value::Missing, other, ordering));
    };
    if col == 0 {
        Ok(compare_value_with_str_ordered(other, key_text, ordering).reverse())
    } else {
        Ok(accumulators[col - 1].compare_finalized(other, ordering)?)
    }
}

fn materialize_single_key_record(
    names: &[String],
    key_value: Value,
    accumulators: &[AccumulatorState],
) -> StreamResult<Record> {
    let mut values = Vec::with_capacity(names.len());
    values.push(key_value);
    for accumulator in accumulators {
        values.push(accumulator.finalize_immutable()?);
    }
    Ok(Record::new(names, values))
}
