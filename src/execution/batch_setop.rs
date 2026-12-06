//! Batch set operations: `UNION ALL`, `INTERSECT [ALL]`, and `EXCEPT [ALL]`.
//!
//! Verified in `lean/Logq/SetOp.lean`:
//! * `unionAll_chunks`: streaming `left` batches followed by `right` batches equals `UNION ALL`.
//! * `intersect_batch_chunks` / `except_batch_chunks`: streaming `left` in arbitrary batches
//!   against the materialized `right` multiplicity bag equals row-by-row execution.
//!
//! Row equality matches `Record::to_tuples()` (`group_key::encode_column` per column plus
//! column-name identity via a per-batch schema id): NULL and MISSING stay distinct,
//! `Int(1) == Float(1.0)`, `-0.0 == 0.0`, and every NaN equals every NaN.

use crate::execution::batch::{BatchSchema, BatchStream, ColumnBatch};
use crate::execution::group_key::encode_column;
use crate::execution::memory::{MemoryReservation, MemoryTracker};
use crate::execution::types::StreamResult;
use crate::simd::bitmap::Bitmap;
use crate::simd::selection::SelectionVector;
use hashbrown::HashMap;
use hashbrown::hash_map::EntryRef;

/// Retained bytes per unique key stored in the right-side multiset, beyond the encoded bytes.
const KEY_OVERHEAD: usize = 64;

type RightStreamFactory = Box<dyn FnOnce() -> StreamResult<Box<dyn BatchStream>>>;

/// Batch-native `UNION ALL` operator: streams all batches from `left`, closes `left` so its
/// worker pool exits, then lazily opens and streams `right`, preserving each batch's own
/// column names and zero-copy column buffers.
pub(crate) struct BatchUnionOperator {
    left: Box<dyn BatchStream>,
    right_factory: Option<RightStreamFactory>,
    right: Option<Box<dyn BatchStream>>,
    left_exhausted: bool,
    schema: BatchSchema,
}

impl BatchUnionOperator {
    pub(crate) fn new_lazy(left: Box<dyn BatchStream>, make_right: RightStreamFactory) -> Self {
        let schema = left.schema().clone();
        Self {
            left,
            right_factory: Some(make_right),
            right: None,
            left_exhausted: false,
            schema,
        }
    }
}

impl BatchStream for BatchUnionOperator {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        if !self.left_exhausted {
            if let Some(batch) = self.left.next_batch()? {
                return Ok(Some(batch));
            }
            self.left.close();
            self.left_exhausted = true;
        }
        if self.right.is_none() {
            if let Some(factory) = self.right_factory.take() {
                self.right = Some(factory()?);
            } else {
                return Ok(None);
            }
        }
        self.right.as_mut().expect("right stream initialized").next_batch()
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {
        self.left.close();
        if let Some(right) = &self.right {
            right.close();
        }
    }
}

/// Shared right-side multiplicity index for `INTERSECT` and `EXCEPT`.
pub(crate) struct RightRowBag {
    /// Distinct column-name vectors seen on the right side (almost always 1 entry).
    schemas: Vec<Vec<String>>,
    /// Encoded `[schema_id: u32 LE, col_0, col_1, ...]` -> remaining multiplicity.
    counts: HashMap<Vec<u8>, usize>,
    memory: MemoryReservation,
}

impl RightRowBag {
    pub(crate) fn build(mut right: Box<dyn BatchStream>, memory: MemoryTracker) -> StreamResult<Self> {
        let mut schemas: Vec<Vec<String>> = Vec::new();
        let mut counts: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut reservation = MemoryReservation::new(memory);
        let mut key = Vec::new();

        while let Some(batch) = right.next_batch()? {
            let sid = match schemas.iter().position(|names| *names == batch.names) {
                Some(idx) => idx as u32,
                None => {
                    let idx = schemas.len() as u32;
                    schemas.push(batch.names.clone());
                    idx
                }
            };
            let sid_bytes = sid.to_le_bytes();
            for row in 0..batch.len {
                if !batch.selection.is_active(row, batch.len) {
                    continue;
                }
                key.clear();
                key.extend_from_slice(&sid_bytes);
                for column in &batch.columns {
                    encode_column(column, row, &mut key);
                }
                match counts.entry_ref(key.as_slice()) {
                    EntryRef::Occupied(mut entry) => {
                        *entry.get_mut() += 1;
                    }
                    EntryRef::Vacant(entry) => {
                        if reservation.is_enabled() {
                            reservation.add(KEY_OVERHEAD.saturating_add(key.len()))?;
                        }
                        entry.insert(1);
                    }
                }
            }
        }
        right.close();
        Ok(Self {
            schemas,
            counts,
            memory: reservation,
        })
    }

    fn schema_id(&self, names: &[String]) -> Option<u32> {
        self.schemas
            .iter()
            .position(|s| s.as_slice() == names)
            .map(|i| i as u32)
    }
}

/// Mode for the shared batch set-difference / intersection operator.
#[derive(Clone, Copy)]
enum SetFilterMode {
    Intersect { all: bool },
    Except { all: bool },
}

/// Batch-native `INTERSECT [ALL]` and `EXCEPT [ALL]` operator.
///
/// Consumes a pre-built right-side multiplicity bag (built before opening `left` so the two
/// branches never contend for parallel workers), then streams left batches zero-copy by
/// narrowing each batch's selection bitmap.
pub(crate) struct BatchSetFilterOperator {
    left: Box<dyn BatchStream>,
    bag: RightRowBag,
    mode: SetFilterMode,
    schema: BatchSchema,
    key: Vec<u8>,
}

impl BatchSetFilterOperator {
    pub(crate) fn new_intersect(left: Box<dyn BatchStream>, bag: RightRowBag, all: bool) -> Self {
        let schema = left.schema().clone();
        Self {
            left,
            bag,
            mode: SetFilterMode::Intersect { all },
            schema,
            key: Vec::new(),
        }
    }

    pub(crate) fn new_except(left: Box<dyn BatchStream>, bag: RightRowBag, all: bool) -> Self {
        let schema = left.schema().clone();
        Self {
            left,
            bag,
            mode: SetFilterMode::Except { all },
            schema,
            key: Vec::new(),
        }
    }
}

impl BatchStream for BatchSetFilterOperator {
    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        let bag = &mut self.bag;

        while let Some(mut batch) = self.left.next_batch()? {
            let Some(sid) = bag.schema_id(&batch.names) else {
                match self.mode {
                    // Column names never appeared on right: no row can match.
                    SetFilterMode::Intersect { .. } => continue,
                    // No row matches right: every active left row survives.
                    SetFilterMode::Except { .. } => {
                        if batch.selection.any_active(batch.len) {
                            return Ok(Some(batch));
                        }
                        continue;
                    }
                }
            };

            let sid_bytes = sid.to_le_bytes();
            let mut selected: Option<Bitmap> = None;

            for row in 0..batch.len {
                if !batch.selection.is_active(row, batch.len) {
                    continue;
                }
                self.key.clear();
                self.key.extend_from_slice(&sid_bytes);
                for column in &batch.columns {
                    encode_column(column, row, &mut self.key);
                }

                let keep = match self.mode {
                    SetFilterMode::Intersect { all } => {
                        if let Some(count) = bag.counts.get_mut(self.key.as_slice()) {
                            if *count > 0 {
                                if all {
                                    *count -= 1;
                                } else {
                                    *count = 0;
                                }
                                true
                            } else {
                                false
                            }
                        } else {
                            false
                        }
                    }
                    SetFilterMode::Except { all } => {
                        if let Some(count) = bag.counts.get_mut(self.key.as_slice()) {
                            if *count > 0 {
                                if all {
                                    *count -= 1;
                                }
                                false
                            } else {
                                true
                            }
                        } else {
                            true
                        }
                    }
                };

                if keep {
                    selected.get_or_insert_with(|| Bitmap::all_unset(batch.len)).set(row);
                }
            }

            if let Some(bitmap) = selected {
                batch.selection = SelectionVector::Bitmap(bitmap);
                return Ok(Some(batch));
            }
        }
        // Release right-side memory reservation once left is exhausted.
        let _ = self.bag.memory.resize(0);
        Ok(None)
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn close(&self) {
        self.left.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::batch::{ColumnType, TypedColumn};
    use crate::execution::batch_limit::BatchLimitOperator;
    use crate::simd::padded_vec::PaddedVec;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct SingleBatch {
        batch: Option<ColumnBatch>,
        schema: BatchSchema,
        closed: Arc<AtomicBool>,
    }

    impl BatchStream for SingleBatch {
        fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
            Ok(self.batch.take())
        }
        fn schema(&self) -> &BatchSchema {
            &self.schema
        }
        fn close(&self) {
            self.closed.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn union_lazy_right_is_not_opened_when_limit_stops_in_left() {
        let schema = BatchSchema {
            names: vec!["x".into()],
            types: vec![ColumnType::Int64],
        };
        let left_closed = Arc::new(AtomicBool::new(false));
        let right_opened = Arc::new(AtomicBool::new(false));
        let right_opened_clone = right_opened.clone();
        let left = Box::new(SingleBatch {
            batch: Some(ColumnBatch {
                columns: vec![TypedColumn::Int64 {
                    data: PaddedVec::from_vec(vec![10, 20, 30]),
                    null: Bitmap::all_set(3),
                    missing: Bitmap::all_set(3),
                }],
                names: vec!["x".into()],
                selection: SelectionVector::All,
                len: 3,
            }),
            schema: schema.clone(),
            closed: left_closed.clone(),
        });
        let union = BatchUnionOperator::new_lazy(
            left,
            Box::new(move || {
                right_opened_clone.store(true, Ordering::SeqCst);
                Ok(Box::new(SingleBatch {
                    batch: None,
                    schema,
                    closed: Arc::new(AtomicBool::new(false)),
                }))
            }),
        );
        let mut limited = BatchLimitOperator::new(Box::new(union), 2);
        let batch = limited.next_batch().unwrap().unwrap();
        assert_eq!(batch.selection.count_active(batch.len), 2);
        assert!(limited.next_batch().unwrap().is_none());
        limited.close();
        assert!(
            !right_opened.load(Ordering::SeqCst),
            "right must not open before left exhausts"
        );
        assert!(
            left_closed.load(Ordering::SeqCst),
            "left should be closed on limit stop"
        );
    }
}
