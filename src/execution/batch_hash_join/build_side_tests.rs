use super::*;
use crate::common::types::{Value, Variables};
use crate::execution::batch::{
    BATCH_SIZE, BatchSchema, BatchStream, BatchToRowAdapter, ColumnBatch, ColumnScope, ColumnType, TypedColumn,
};
use crate::execution::batch::{PrecomputedBatchStream, ScopedBatchStream};
use crate::execution::memory::MemoryTracker;
use crate::execution::types::{LogicalJoinType, StreamError};
use crate::functions::FunctionRegistry;
use crate::simd::bitmap::Bitmap;
use crate::simd::padded_vec::PaddedVecBuilder;
use crate::simd::selection::SelectionVector;
use crate::syntax::ast::{PathExpr, PathSegment};
use std::sync::Arc;

fn mixed(values: &[Value]) -> TypedColumn {
    let mut null = Bitmap::all_set(values.len());
    let mut missing = Bitmap::all_set(values.len());
    for (row, value) in values.iter().enumerate() {
        match value {
            Value::Null => null.unset(row),
            Value::Missing => missing.unset(row),
            _ => {}
        }
    }
    TypedColumn::Mixed {
        data: values.to_vec(),
        null,
        missing,
    }
}

fn ints(values: &[Option<i64>]) -> TypedColumn {
    let mut data = PaddedVecBuilder::with_capacity(values.len());
    let mut null = Bitmap::all_set(values.len());
    for (row, value) in values.iter().enumerate() {
        data.push(value.unwrap_or(0));
        if value.is_none() {
            null.unset(row);
        }
    }
    TypedColumn::Int64 {
        data: data.seal(),
        null,
        missing: Bitmap::all_set(values.len()),
    }
}

fn floats(values: &[f64]) -> TypedColumn {
    let mut data = PaddedVecBuilder::with_capacity(values.len());
    for value in values {
        data.push(*value);
    }
    TypedColumn::Float64 {
        data: data.seal(),
        null: Bitmap::all_set(values.len()),
        missing: Bitmap::all_set(values.len()),
    }
}

fn strings(values: &[&str]) -> TypedColumn {
    let mut data = PaddedVecBuilder::with_capacity(16);
    let mut offsets = PaddedVecBuilder::with_capacity(values.len() + 1);
    offsets.push(0u32);
    for value in values {
        data.extend_from_slice(value.as_bytes());
        offsets.push(data.len() as u32);
    }
    TypedColumn::Utf8 {
        data: data.seal(),
        offsets: offsets.seal(),
        null: Bitmap::all_set(values.len()),
        missing: Bitmap::all_set(values.len()),
    }
}

/// One input: its column names and its batches (each with the rows that are active).
#[derive(Clone)]
struct Input {
    alias: &'static str,
    names: Vec<&'static str>,
    batches: Vec<(Vec<TypedColumn>, Option<Vec<usize>>)>,
}

impl Input {
    fn stream(&self) -> Box<dyn BatchStream> {
        let names: Vec<String> = self.names.iter().map(|name| (*name).to_string()).collect();
        let batches = self
            .batches
            .iter()
            .map(|(columns, active)| {
                let len = match &columns[0] {
                    TypedColumn::Mixed { data, .. } => data.len(),
                    TypedColumn::Int64 { data, .. } => data.len(),
                    TypedColumn::Float64 { data, .. } => data.len(),
                    TypedColumn::Utf8 { offsets, .. } => offsets.len() - 1,
                    _ => unreachable!("test column"),
                };
                let selection = match active {
                    None => SelectionVector::All,
                    Some(rows) => {
                        let mut bitmap = Bitmap::all_unset(len);
                        for &row in rows {
                            bitmap.set(row);
                        }
                        SelectionVector::Bitmap(bitmap)
                    }
                };
                ColumnBatch {
                    columns: columns.clone(),
                    names: names.clone(),
                    selection,
                    len,
                }
            })
            .collect();
        let schema = BatchSchema {
            types: vec![ColumnType::Mixed; names.len()],
            names,
        };
        Box::new(ScopedBatchStream::new(
            Box::new(PrecomputedBatchStream::new(batches, schema)),
            self.alias.to_string(),
            true,
        ))
    }
}

fn key(alias: &str, name: &str) -> PathExpr {
    PathExpr::new(vec![
        PathSegment::AttrName(alias.to_string()),
        PathSegment::AttrName(name.to_string()),
    ])
}

type Rows = (Vec<String>, Vec<ColumnScope>, Vec<Vec<Value>>);

fn drain(mut join: BatchHashJoinOperator) -> Rows {
    let names = join.schema().names.clone();
    let scopes = join.scopes().to_vec();
    let mut rows = Vec::new();
    while let Some(batch) = join.next_batch().unwrap() {
        for row in 0..batch.len {
            if batch.selection.is_active(row, batch.len) {
                rows.push(
                    batch
                        .columns
                        .iter()
                        .map(|column| BatchToRowAdapter::extract_value(column, row))
                        .collect(),
                );
            }
        }
    }
    (names, scopes, rows)
}

fn registry() -> Arc<FunctionRegistry> {
    Arc::new(crate::functions::register_all().unwrap())
}

/// The join with its table built on the right input, as every join was built before.
fn right_build(left: &Input, right: &Input, keys: &[&'static str]) -> Rows {
    let right_keys: Vec<PathExpr> = keys.iter().map(|name| key(right.alias, name)).collect();
    let left_keys: Vec<PathExpr> = keys.iter().map(|name| key(left.alias, name)).collect();
    let table = HashJoinTable::build(right.stream(), &right_keys, MemoryTracker::default()).unwrap();
    drain(BatchHashJoinOperator::new(
        left.stream(),
        table,
        JoinProbeSpec {
            left_key_fields: left_keys,
            residual: None,
            join_type: LogicalJoinType::Inner,
            projections: None,
            variables: Variables::new(),
            registry: registry(),
        },
    ))
}

/// The join with its table built on the left input, and the rows its right table retains.
fn left_build(left: &Input, right: &Input, keys: &[&'static str]) -> (Rows, usize) {
    let right_keys: Vec<PathExpr> = keys.iter().map(|name| key(right.alias, name)).collect();
    let left_keys: Vec<PathExpr> = keys.iter().map(|name| key(left.alias, name)).collect();
    let tracker = HashJoinTable::build_tracker(MemoryTracker::default());
    let left_table = HashJoinTable::build_in(left.stream(), &left_keys, tracker.clone()).unwrap();
    let tagged = JoinKeyTagOperator::new(right.stream(), left_table.clone(), right_keys);
    let right_table = HashJoinTable::build_bucketed(Box::new(tagged), &left_table, tracker).unwrap();
    let retained = right_table.rows;
    let rows = drain(BatchHashJoinOperator::new(
        Box::new(TableReplayStream::new(left_table)),
        right_table,
        JoinProbeSpec {
            left_key_fields: left_keys,
            residual: None,
            join_type: LogicalJoinType::Inner,
            projections: None,
            variables: Variables::new(),
            registry: registry(),
        },
    ));
    (rows, retained)
}

fn int(value: i64) -> Value {
    Value::Int(value)
}

fn float(value: f64) -> Value {
    Value::Float(ordered_float::OrderedFloat(value))
}

fn text(value: &str) -> Value {
    Value::String(value.to_string().into())
}

/// `bucketJoin_eq_joinSpec` on every kind of key index: names, scopes, rows and their order
/// are those of the right-side build, and the right table keeps only the rows that match.
#[test]
fn the_left_side_build_returns_the_rows_of_the_right_side_build() {
    let tags = |prefix: &str, count: usize| -> TypedColumn {
        mixed(&(0..count).map(|i| text(&format!("{prefix}{i}"))).collect::<Vec<_>>())
    };
    let cases: Vec<(&str, Input, Input, Vec<&'static str>, usize)> = vec![
        (
            "dense Int64 keys with duplicates, NULL and MISSING on both sides",
            Input {
                alias: "l",
                names: vec!["k", "t"],
                batches: vec![
                    (
                        vec![
                            mixed(&[int(2), int(1), Value::Null, int(2), Value::Missing, int(7)]),
                            tags("l", 6),
                        ],
                        None,
                    ),
                    (vec![ints(&[Some(1), None, Some(3)]), tags("m", 3)], None),
                ],
            },
            Input {
                alias: "r",
                names: vec!["k", "u"],
                batches: vec![
                    (
                        vec![ints(&[Some(1), Some(2), None, Some(1), Some(9)]), tags("r", 5)],
                        None,
                    ),
                    (
                        vec![mixed(&[int(3), Value::Missing, int(2), int(8)]), tags("s", 4)],
                        None,
                    ),
                ],
            },
            vec!["k"],
            5,
        ),
        (
            "sparse Int64 keys",
            Input {
                alias: "l",
                names: vec!["k", "t"],
                batches: vec![(
                    vec![ints(&[Some(1_000_000), Some(5), Some(-70_000), Some(5)]), tags("l", 4)],
                    None,
                )],
            },
            Input {
                alias: "r",
                names: vec!["k", "u"],
                batches: vec![(
                    vec![
                        ints(&[Some(5), Some(-70_000), Some(42), Some(1_000_000), Some(5)]),
                        tags("r", 5),
                    ],
                    None,
                )],
            },
            vec!["k"],
            4,
        ),
        (
            "an integer on one side and the equal float on the other",
            Input {
                alias: "l",
                names: vec!["k", "t"],
                batches: vec![(vec![ints(&[Some(1), Some(0), Some(2)]), tags("l", 3)], None)],
            },
            Input {
                alias: "r",
                names: vec!["k", "u"],
                batches: vec![(vec![floats(&[1.0, -0.0, 2.5, 2.0, 0.0]), tags("r", 5)], None)],
            },
            vec!["k"],
            4,
        ),
        (
            "floats on the left, integers and floats on the right",
            Input {
                alias: "l",
                names: vec!["k", "t"],
                batches: vec![(vec![floats(&[1.0, -0.0, 2.5]), tags("l", 3)], None)],
            },
            Input {
                alias: "r",
                names: vec!["k", "u"],
                batches: vec![(
                    vec![mixed(&[int(1), int(0), float(2.5), float(0.0), int(3)]), tags("r", 5)],
                    None,
                )],
            },
            vec!["k"],
            4,
        ),
        (
            "string keys",
            Input {
                alias: "l",
                names: vec!["k", "t"],
                batches: vec![(vec![strings(&["b", "a", "b", "z"]), tags("l", 4)], None)],
            },
            Input {
                alias: "r",
                names: vec!["k", "u"],
                batches: vec![(
                    vec![
                        mixed(&[text("a"), text("b"), int(1), text("c"), text("a")]),
                        tags("r", 5),
                    ],
                    None,
                )],
            },
            vec!["k"],
            3,
        ),
        (
            "two keys",
            Input {
                alias: "l",
                names: vec!["k", "j", "t"],
                batches: vec![(
                    vec![
                        ints(&[Some(1), Some(1), Some(2), None]),
                        strings(&["x", "y", "x", "x"]),
                        tags("l", 4),
                    ],
                    None,
                )],
            },
            Input {
                alias: "r",
                names: vec!["k", "j", "u"],
                batches: vec![(
                    vec![
                        mixed(&[int(1), float(1.0), int(2), int(2), int(1)]),
                        mixed(&[text("y"), text("x"), text("y"), text("x"), Value::Null]),
                        tags("r", 5),
                    ],
                    None,
                )],
            },
            vec!["k", "j"],
            3,
        ),
        (
            "boolean keys",
            Input {
                alias: "l",
                names: vec!["k", "t"],
                batches: vec![(
                    vec![mixed(&[Value::Boolean(true), Value::Boolean(false)]), tags("l", 2)],
                    None,
                )],
            },
            Input {
                alias: "r",
                names: vec!["k", "u"],
                batches: vec![(
                    vec![
                        mixed(&[
                            Value::Boolean(false),
                            int(1),
                            Value::Boolean(false),
                            Value::Boolean(true),
                        ]),
                        tags("r", 4),
                    ],
                    None,
                )],
            },
            vec!["k"],
            3,
        ),
        (
            "inactive rows on both sides",
            Input {
                alias: "l",
                names: vec!["k", "t"],
                batches: vec![(
                    vec![ints(&[Some(1), Some(2), Some(1), Some(3)]), tags("l", 4)],
                    Some(vec![1, 2]),
                )],
            },
            Input {
                alias: "r",
                names: vec!["k", "u"],
                batches: vec![(
                    vec![ints(&[Some(1), Some(2), Some(1), Some(2), Some(3)]), tags("r", 5)],
                    Some(vec![0, 3, 4]),
                )],
            },
            vec!["k"],
            2,
        ),
        (
            "a bare column in both inputs, absent from some right rows",
            Input {
                alias: "l",
                names: vec!["k", "v"],
                batches: vec![(
                    vec![ints(&[Some(1), Some(2)]), mixed(&[text("left-1"), text("left-2")])],
                    None,
                )],
            },
            Input {
                alias: "r",
                names: vec!["k", "v"],
                batches: vec![(
                    vec![
                        ints(&[Some(2), Some(1), Some(2)]),
                        mixed(&[Value::Missing, text("right"), Value::Null]),
                    ],
                    None,
                )],
            },
            vec!["k"],
            3,
        ),
        (
            "no key in common",
            Input {
                alias: "l",
                names: vec!["k", "t"],
                batches: vec![(vec![ints(&[Some(1), Some(2)]), tags("l", 2)], None)],
            },
            Input {
                alias: "r",
                names: vec!["k", "u"],
                batches: vec![(vec![ints(&[Some(3), None]), tags("r", 2)], None)],
            },
            vec!["k"],
            0,
        ),
        (
            "an empty left input",
            Input {
                alias: "l",
                names: vec!["k", "t"],
                batches: vec![],
            },
            Input {
                alias: "r",
                names: vec!["k", "u"],
                batches: vec![(vec![ints(&[Some(3)]), tags("r", 1)], None)],
            },
            vec!["k"],
            0,
        ),
        (
            "an empty right input",
            Input {
                alias: "l",
                names: vec!["k", "t"],
                batches: vec![(vec![ints(&[Some(3)]), tags("l", 1)], None)],
            },
            Input {
                alias: "r",
                names: vec!["k", "u"],
                batches: vec![],
            },
            vec!["k"],
            0,
        ),
    ];
    for (name, left, right, keys, retained) in cases {
        let expected = right_build(&left, &right, &keys);
        let (actual, kept) = left_build(&left, &right, &keys);
        assert_eq!(actual, expected, "{name}");
        assert_eq!(kept, retained, "{name}: right rows retained");
    }
}

/// The replay of the left table spans several batches: each batch's rows find their own
/// bucket (`probe_base`), and a row with more matches than a batch holds keeps their order.
#[test]
fn the_left_side_build_keeps_the_order_across_batches() {
    let left_rows = 2 * BATCH_SIZE + 300;
    let left = Input {
        alias: "l",
        names: vec!["k", "t"],
        batches: vec![(
            vec![
                ints(&(0..left_rows).map(|i| Some((i % 37) as i64)).collect::<Vec<_>>()),
                ints(&(0..left_rows).map(|i| Some(i as i64)).collect::<Vec<_>>()),
            ],
            None,
        )],
    };
    let right_rows = BATCH_SIZE + 500;
    let right = Input {
        alias: "r",
        names: vec!["k", "u"],
        batches: vec![
            (
                vec![
                    ints(&(0..right_rows).map(|i| Some((i % 53) as i64)).collect::<Vec<_>>()),
                    ints(&(0..right_rows).map(|i| Some(i as i64)).collect::<Vec<_>>()),
                ],
                None,
            ),
            (
                vec![
                    ints(&vec![Some(36); 2 * BATCH_SIZE]),
                    ints(&(0..2 * BATCH_SIZE).map(|i| Some(-(i as i64))).collect::<Vec<_>>()),
                ],
                None,
            ),
        ],
    };
    let expected = right_build(&left, &right, &["k"]);
    assert!(expected.2.len() > 100 * BATCH_SIZE);
    let (actual, _) = left_build(&left, &right, &["k"]);
    assert_eq!(actual, expected);
}

fn drain_stream(mut stream: Box<dyn BatchStream>) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        for row in 0..batch.len {
            if batch.selection.is_active(row, batch.len) {
                rows.push(
                    batch
                        .columns
                        .iter()
                        .map(|column| BatchToRowAdapter::extract_value(column, row))
                        .collect(),
                );
            }
        }
    }
    rows
}

/// `bucketJoin_chunks`: emitting the join morsel by morsel, in morsel order, gives the rows
/// of emitting it in one piece, for every number of morsels; the morsels' row ranges are
/// consecutive, and a left row's matches stay in one morsel.
#[test]
fn the_left_side_join_is_the_same_in_every_number_of_morsels() {
    let left_rows = 3 * BATCH_SIZE + 17;
    // Keys 0..40: key 0 has one huge bucket, keys 1..20 a few rows each, 20..40 none.
    let left = Input {
        alias: "l",
        names: vec!["k", "t"],
        batches: vec![(
            vec![
                ints(
                    &(0..left_rows)
                        .map(|i| if i % 97 == 5 { None } else { Some((i % 40) as i64) })
                        .collect::<Vec<_>>(),
                ),
                ints(&(0..left_rows).map(|i| Some(i as i64)).collect::<Vec<_>>()),
            ],
            None,
        )],
    };
    let right_rows = 2 * BATCH_SIZE;
    let right = Input {
        alias: "r",
        names: vec!["k", "u"],
        batches: vec![(
            vec![
                ints(
                    &(0..right_rows)
                        .map(|i| Some(if i % 3 == 0 { 0 } else { (i % 19 + 1) as i64 }))
                        .collect::<Vec<_>>(),
                ),
                ints(&(0..right_rows).map(|i| Some(i as i64)).collect::<Vec<_>>()),
            ],
            None,
        )],
    };
    let (left_keys, right_keys) = (vec![key("l", "k")], vec![key("r", "k")]);
    let tracker = HashJoinTable::build_tracker(MemoryTracker::default());
    let left_table = HashJoinTable::build_in(left.stream(), &left_keys, tracker.clone()).unwrap();
    let tagged = JoinKeyTagOperator::new(right.stream(), left_table.clone(), right_keys);
    let right_table = HashJoinTable::build_bucketed(Box::new(tagged), &left_table, tracker).unwrap();
    let source = BucketJoinSource::new(
        left_table,
        right_table,
        JoinProbeSpec {
            left_key_fields: left_keys,
            residual: None,
            join_type: LogicalJoinType::Inner,
            projections: None,
            variables: Variables::new(),
            registry: registry(),
        },
    );
    let whole = drain_stream(source.open());
    assert_eq!(whole.len() as u64, source.pairs());
    assert_eq!(whole, right_build(&left, &right, &["k"]).2);

    for morsels in [1, 2, 3, 7, 12, 64, 1000, 100_000] {
        let mut rows = Vec::new();
        let mut next_row = 0;
        for morsel in 0..morsels {
            let range = source.morsel_rows(morsel, morsels);
            assert!(range.start >= next_row, "{morsels} morsels: ranges overlap");
            // Rows skipped between two morsels have no match.
            for skipped in next_row..range.start {
                assert_eq!(source.pairs_before[skipped], source.pairs_before[skipped + 1]);
            }
            next_row = range.end;
            rows.extend(drain_stream(source.open_morsel(morsel, morsels)));
        }
        assert_eq!(rows, whole, "{morsels} morsels");
    }

    // A streaming sink gets morsels of two batches of pairs; a stateful one a range per worker.
    let pairs = source.pairs();
    assert_eq!(
        source.plan_morsels(4, true),
        (4, pairs.div_ceil(join_morsel_pairs()) as usize)
    );
    assert_eq!(source.plan_morsels(4, false), (4, 4));
    assert_eq!(source.plan_morsels(1, false), (1, 1));
}

/// A join in which nothing matches has no morsel, and no rows.
#[test]
fn a_left_side_join_without_matches_has_no_morsel() {
    let left = Input {
        alias: "l",
        names: vec!["k"],
        batches: vec![(vec![ints(&[Some(1), Some(2)])], None)],
    };
    let right = Input {
        alias: "r",
        names: vec!["k"],
        batches: vec![(vec![ints(&[Some(3), None])], None)],
    };
    let (left_keys, right_keys) = (vec![key("l", "k")], vec![key("r", "k")]);
    let tracker = HashJoinTable::build_tracker(MemoryTracker::default());
    let left_table = HashJoinTable::build_in(left.stream(), &left_keys, tracker.clone()).unwrap();
    let tagged = JoinKeyTagOperator::new(right.stream(), left_table.clone(), right_keys);
    let right_table = HashJoinTable::build_bucketed(Box::new(tagged), &left_table, tracker).unwrap();
    let source = BucketJoinSource::new(
        left_table,
        right_table,
        JoinProbeSpec {
            left_key_fields: left_keys,
            residual: None,
            join_type: LogicalJoinType::Inner,
            projections: None,
            variables: Variables::new(),
            registry: registry(),
        },
    );
    assert_eq!(source.plan_morsels(8, true), (0, 0));
    assert_eq!(source.plan_morsels(8, false), (0, 0));
    assert!(drain_stream(source.open()).is_empty());
}

/// Both tables of a left-side build are charged to one tracker, and a build that does not
/// fit fails (the planner then runs the right-side build) and releases what it charged.
#[test]
fn the_left_side_build_is_charged_to_the_tracker() {
    let rows = 4 * BATCH_SIZE;
    let left = Input {
        alias: "l",
        names: vec!["k"],
        batches: vec![(vec![ints(&[Some(1), Some(2), Some(3)])], None)],
    };
    let right = Input {
        alias: "r",
        names: vec!["k", "u"],
        batches: vec![(
            vec![
                ints(&(0..rows).map(|i| Some((i % 3 + 1) as i64)).collect::<Vec<_>>()),
                ints(&(0..rows).map(|i| Some(i as i64)).collect::<Vec<_>>()),
            ],
            None,
        )],
    };
    let (left_keys, right_keys) = (vec![key("l", "k")], vec![key("r", "k")]);
    let build = |limit: usize| {
        let tracker = MemoryTracker::new(Some(limit));
        let left_table = HashJoinTable::build_in(left.stream(), &left_keys, tracker.clone())?;
        let tagged = JoinKeyTagOperator::new(right.stream(), left_table.clone(), right_keys.clone());
        let right_table = HashJoinTable::build_bucketed(Box::new(tagged), &left_table, tracker.clone())?;
        Ok::<_, StreamError>((tracker, left_table, right_table))
    };
    let (tracker, left_table, right_table) = build(1 << 20).unwrap();
    // Each right row: a 10-byte key, a 10-byte value and 16 bytes of chain.
    assert!(tracker.used() >= rows * 36, "{} bytes charged", tracker.used());
    drop((left_table, right_table));
    assert_eq!(tracker.used(), 0);
    assert!(matches!(build(rows * 8), Err(StreamError::MemoryBudgetExceeded)));
}
