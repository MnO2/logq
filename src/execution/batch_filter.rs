//! The batch WHERE operator: folds constants, evaluates the predicate over each batch with
//! `evaluate_batch_predicate_in_row_order`, and narrows the selection vector. When a row fails,
//! it passes on the rows before it that satisfy the predicate and then raises that row's error.

use crate::common::types::Variables;
use crate::execution::batch::*;
use crate::execution::batch_predicate::evaluate_batch_predicate_in_row_order_scoped;
use crate::execution::types::{Formula, StreamResult};
use crate::functions::FunctionRegistry;
use crate::simd::selection::SelectionVector;
use std::sync::Arc;

pub(crate) struct BatchFilterOperator {
    child: Box<dyn BatchStream>,
    formula: Formula,
    variables: Variables,
    registry: Arc<FunctionRegistry>,
    schema: BatchSchema,
    scopes: Vec<ColumnScope>,
    failed: DeferredError,
}

impl BatchFilterOperator {
    pub fn new(
        child: Box<dyn BatchStream>,
        formula: Formula,
        variables: Variables,
        registry: Arc<FunctionRegistry>,
    ) -> Self {
        let schema = BatchSchema {
            names: child.schema().names.clone(),
            types: child.schema().types.clone(),
        };
        let scopes = child.scopes().to_vec();
        // Fold constant sub-expressions before execution
        let formula = formula.fold_constants();
        Self {
            child,
            formula,
            variables,
            registry,
            schema,
            scopes,
            failed: DeferredError::default(),
        }
    }
}

impl BatchStream for BatchFilterOperator {
    fn plan_children(&self) -> Vec<crate::execution::plan_trace::PlanChild<'_>> {
        vec![crate::execution::plan_trace::PlanChild::Batch(self.child.as_ref())]
    }

    fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
        self.failed.raise()?;
        while let Some(mut batch) = self.child.next_batch()? {
            let result_bm = match evaluate_batch_predicate_in_row_order_scoped(
                &self.formula,
                &batch,
                &self.scopes,
                &self.variables,
                &self.registry,
            ) {
                Ok(bitmap) => bitmap,
                Err(failure) => {
                    // Only active rows are evaluated, so `passed` is within the selection.
                    batch.selection = SelectionVector::Bitmap(failure.passed);
                    return self.failed.defer(batch, failure.error);
                }
            };

            // Combine with existing selection
            let new_selection = match batch.selection {
                SelectionVector::All => SelectionVector::Bitmap(result_bm),
                SelectionVector::Bitmap(ref existing) => SelectionVector::Bitmap(existing.and(&result_bm)),
            };

            batch.selection = new_selection;

            if batch.selection.any_active(batch.len) {
                return Ok(Some(batch));
            }
            // All rows filtered out — skip batch, pull next
        }
        Ok(None)
    }

    fn schema(&self) -> &BatchSchema {
        &self.schema
    }

    fn scopes(&self) -> &[ColumnScope] {
        &self.scopes
    }

    fn close(&self) {
        self.child.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::position::Position;
    use crate::common::types::Value;
    use crate::execution::types::{Expression, Formula, Relation};
    use crate::simd::bitmap::Bitmap;
    use crate::simd::padded_vec::PaddedVecBuilder;
    use crate::syntax::ast::{PathExpr, PathSegment};

    /// Batches in order; panics if pulled after the error, which must come from the filter.
    struct Batches(std::collections::VecDeque<ColumnBatch>, BatchSchema);

    impl BatchStream for Batches {
        fn next_batch(&mut self) -> StreamResult<Option<ColumnBatch>> {
            Ok(Some(self.0.pop_front().expect("no pull after the failing batch")))
        }
        fn schema(&self) -> &BatchSchema {
            &self.1
        }
        fn close(&self) {}
    }

    #[test]
    fn failing_row_passes_the_matches_before_it_and_raises_its_error_next() {
        // Rows: TRUE, FALSE, `s like 'a%'` fails, TRUE. A second batch must not be read.
        let batch = || ColumnBatch {
            columns: vec![crate::execution::json_batch_scan::typed_column(vec![
                Value::String("ab".into()),
                Value::String("cd".into()),
                Value::Int(5),
                Value::String("ab".into()),
            ])],
            names: vec!["s".into()],
            selection: SelectionVector::All,
            len: 4,
        };
        let schema = BatchSchema {
            names: vec!["s".into()],
            types: vec![ColumnType::Mixed],
        };
        let formula = Formula::Like(
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "s".into(),
            )]))),
            Box::new(Expression::Constant(Value::String("a%".into()))),
            Position::UNKNOWN,
        );
        let mut filter = BatchFilterOperator::new(
            Box::new(Batches(vec![batch()].into(), schema.clone())),
            formula.clone(),
            Variables::new(),
            Arc::new(crate::functions::register_all().unwrap()),
        );
        let passed = filter.next_batch().unwrap().unwrap();
        let rows: Vec<_> = (0..4).filter(|&row| passed.selection.is_active(row, 4)).collect();
        assert_eq!(rows, [0]);
        assert_eq!(filter.next_batch().err().unwrap().to_string(), "Type Mismatch");

        // When no row before the failing one passes, the error comes at once.
        let mut first = batch();
        let mut active = Bitmap::all_unset(4);
        active.set(1);
        active.set(2);
        first.selection = SelectionVector::Bitmap(active);
        let mut filter = BatchFilterOperator::new(
            Box::new(Batches(vec![first].into(), schema)),
            formula,
            Variables::new(),
            Arc::new(crate::functions::register_all().unwrap()),
        );
        assert_eq!(filter.next_batch().err().unwrap().to_string(), "Type Mismatch");
    }

    #[test]
    fn test_batch_filter_narrows_selection() {
        let mut data_builder = PaddedVecBuilder::<u8>::new();
        let mut offsets_builder = PaddedVecBuilder::<u32>::with_capacity(5);
        offsets_builder.push(0);
        for s in &["200", "404", "200", "500"] {
            data_builder.extend_from_slice(s.as_bytes());
            offsets_builder.push(data_builder.len() as u32);
        }
        let col = TypedColumn::Utf8 {
            data: data_builder.seal(),
            offsets: offsets_builder.seal(),
            null: Bitmap::all_set(4),
            missing: Bitmap::all_set(4),
        };
        let batch = ColumnBatch {
            columns: vec![col],
            names: vec!["status".to_string()],
            selection: SelectionVector::All,
            len: 4,
        };

        struct OneBatch {
            batch: Option<ColumnBatch>,
            schema: BatchSchema,
        }
        impl BatchStream for OneBatch {
            fn next_batch(&mut self) -> crate::execution::types::StreamResult<Option<ColumnBatch>> {
                Ok(self.batch.take())
            }
            fn schema(&self) -> &BatchSchema {
                &self.schema
            }
            fn close(&self) {}
        }

        let formula = Formula::Predicate(
            Relation::Equal,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "status".to_string(),
            )]))),
            Box::new(Expression::Constant(Value::String("200".to_string().into()))),
            Position::UNKNOWN,
        );

        let registry = Arc::new(crate::functions::register_all().unwrap());
        let schema = BatchSchema {
            names: vec!["status".to_string()],
            types: vec![ColumnType::Utf8],
        };
        let mut filter = BatchFilterOperator::new(
            Box::new(OneBatch {
                batch: Some(batch),
                schema,
            }),
            formula,
            Variables::new(),
            registry,
        );

        let result = filter.next_batch().unwrap().unwrap();
        assert_eq!(result.selection.count_active(result.len), 2);
        assert!(result.selection.is_active(0, result.len));
        assert!(!result.selection.is_active(1, result.len));
        assert!(result.selection.is_active(2, result.len));
        assert!(!result.selection.is_active(3, result.len));
    }

    #[test]
    fn test_batch_filter_skips_empty_batches() {
        use crate::simd::padded_vec::PaddedVec;
        // All rows filtered out
        let col = TypedColumn::Int64 {
            data: PaddedVec::from_vec(vec![1, 2, 3]),
            null: Bitmap::all_set(3),
            missing: Bitmap::all_set(3),
        };
        let batch = ColumnBatch {
            columns: vec![col],
            names: vec!["x".to_string()],
            selection: SelectionVector::All,
            len: 3,
        };

        struct OneBatch {
            batch: Option<ColumnBatch>,
            schema: BatchSchema,
        }
        impl BatchStream for OneBatch {
            fn next_batch(&mut self) -> crate::execution::types::StreamResult<Option<ColumnBatch>> {
                Ok(self.batch.take())
            }
            fn schema(&self) -> &BatchSchema {
                &self.schema
            }
            fn close(&self) {}
        }

        // Filter: x > 100 — nothing matches
        let formula = Formula::Predicate(
            Relation::MoreThan,
            Box::new(Expression::Variable(PathExpr::new(vec![PathSegment::AttrName(
                "x".to_string(),
            )]))),
            Box::new(Expression::Constant(Value::Int(100))),
            Position::UNKNOWN,
        );

        let registry = Arc::new(crate::functions::register_all().unwrap());
        let schema = BatchSchema {
            names: vec!["x".to_string()],
            types: vec![ColumnType::Int64],
        };
        let mut filter = BatchFilterOperator::new(
            Box::new(OneBatch {
                batch: Some(batch),
                schema,
            }),
            formula,
            Variables::new(),
            registry,
        );

        // Should return None since all rows are filtered
        assert!(filter.next_batch().unwrap().is_none());
    }
}
