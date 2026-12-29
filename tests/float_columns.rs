//! Filters and aggregates on floating-point columns, checked against plain
//! Rust arithmetic on rows in files, in the buffer and with corrections.
use arrow::array::*;
use arrow::datatypes::{Float64Type, Int64Type};
use chunk_db::query::{FilterOp, FilterValue};
use chunk_db::{ChunkDb, Filter, RecordBatch, TableBuilder};
use std::collections::BTreeMap;
use std::sync::Arc;

const T: &str = "readings";
type Row = (Option<f64>, Option<f32>);

fn batch(rows: &BTreeMap<i64, Row>) -> RecordBatch {
    let ids = Int64Array::from_iter_values(rows.keys().copied());
    let wide = Float64Array::from_iter(rows.values().map(|r| r.0));
    let narrow = Float32Array::from_iter(rows.values().map(|r| r.1));
    RecordBatch::try_from_iter_with_nullable([
        ("id", Arc::new(ids) as ArrayRef, false),
        ("wide", Arc::new(wide) as ArrayRef, true),
        ("narrow", Arc::new(narrow) as ArrayRef, true),
    ])
    .unwrap()
}

/// Corrections name the stored row, not only its key.
fn correct(db: &ChunkDb, rows: &BTreeMap<i64, Row>) {
    let values = batch(rows);
    let ids = UInt64Array::from_iter_values(rows.keys().map(|id| *id as u64 ^ (1 << 63)));
    let mut columns = vec![("__row_id", Arc::new(ids) as ArrayRef, false)];
    for name in ["id", "wide", "narrow"] {
        columns.push((name, values[name].clone(), name != "id"));
    }
    let batch = RecordBatch::try_from_iter_with_nullable(columns).unwrap();
    db.update_rows(T, &batch).unwrap();
}

/// An increasing measure, so that row groups can be skipped, with specials.
fn sample(ids: std::ops::Range<i64>) -> BTreeMap<i64, Row> {
    ids.map(|id| {
        let value = match id % 97 {
            0 => None,
            1 => Some(f64::NAN),
            2 => Some(-0.0),
            3 => Some(0.0),
            4 => Some(f64::INFINITY),
            5 => Some(f64::NEG_INFINITY),
            6 => Some(f64::from_bits(1)),
            _ => Some(id as f64 / 10.0 - 700.0),
        };
        (id, (value, value.map(|v| v as f32)))
    })
    .collect()
}

fn open(path: &str) -> ChunkDb {
    let mut db = ChunkDb::open(path).unwrap();
    let config = TableBuilder::new(T, path)
        .add_column("id", "Int64", false)
        .add_column("wide", "Float64", true)
        .add_column("narrow", "Float32", true)
        .chunk_rows(1 << 20)
        .with_primary_key_as_row_id("id")
        .build();
    db.create_table(config).unwrap();
    db
}

fn holds(op: FilterOp, value: f64, bound: f64) -> bool {
    match op {
        FilterOp::Eq => value == bound,
        FilterOp::NotEq => value != bound,
        FilterOp::Gt => value > bound,
        FilterOp::GtEq => value >= bound,
        FilterOp::Lt => value < bound,
        FilterOp::LtEq => value <= bound,
    }
}

async fn verify(db: &ChunkDb, model: &BTreeMap<i64, Row>) {
    use FilterOp::*;
    let bounds = [
        0.0,
        -0.0,
        0.1,
        299.9,
        -699.3,
        1e300,
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::from(0.1f32),
        f64::from(299.9f32),
    ];
    for column in ["wide", "narrow"] {
        let value = |row: &Row| match column {
            "wide" => row.0,
            _ => row.1.map(f64::from),
        };
        for op in [Eq, NotEq, Gt, GtEq, Lt, LtEq] {
            for bound in bounds {
                let filter = Filter {
                    column: column.into(),
                    op,
                    value: FilterValue::Float(bound),
                };
                let expected: Vec<(i64, f64)> = model
                    .iter()
                    .filter_map(|(id, row)| Some((*id, value(row)?)))
                    .filter(|(_, v)| holds(op, *v, bound))
                    .collect();
                let query = || db.select(&["id", column]).from(T).filter(filter.clone());
                let mut found = Vec::new();
                for batch in query().execute().await.unwrap() {
                    let ids = batch.column(0).as_primitive::<Int64Type>();
                    assert_eq!(batch.column(1).null_count(), 0);
                    found.extend_from_slice(ids.values());
                }
                found.sort_unstable();
                let ids: Vec<i64> = expected.iter().map(|row| row.0).collect();
                assert_eq!(found, ids, "{filter:?}");

                let values = || expected.iter().map(|row| row.1);
                let nan = values().any(f64::is_nan);
                let best = |pick: fn(f64, f64) -> f64| {
                    let pick = |a: f64, b: f64| if (a + b).is_nan() && nan { f64::NAN } else { pick(a, b) };
                    values().reduce(pick)
                };
                same(query().min_f64(column).await.unwrap(), best(f64::min));
                same(query().max_f64(column).await.unwrap(), best(f64::max));
                let sum: f64 = values().sum();
                let found = query().sum_f64(column).await.unwrap();
                let scale: f64 = values().map(f64::abs).filter(|v| v.is_finite()).sum();
                assert!(
                    (found - sum).abs() <= 1e-9 * scale || found == sum || (found.is_nan() && sum.is_nan()),
                    "{filter:?}: {found} instead of {sum}"
                );
            }
        }
    }
}

fn same(found: Option<f64>, expected: Option<f64>) {
    let equal = match (found, expected) {
        (Some(a), Some(b)) => a == b || (a.is_nan() && b.is_nan()),
        (a, b) => a == b,
    };
    assert!(equal, "{found:?} instead of {expected:?}");
}

#[tokio::test]
async fn every_operator_matches_ieee_arithmetic() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let db = open(path);
    // Three row groups in one file, then rows in the buffer.
    let mut model = sample(0..20_000);
    db.insert(T, &batch(&model)).unwrap();
    verify(&db, &model).await;
    let buffered = sample(20_000..20_300);
    db.insert_buffered(T, &batch(&buffered)).unwrap();
    model.extend(buffered);
    verify(&db, &model).await;
    // Corrections move values across the limits of their row groups.
    let changes: BTreeMap<i64, Row> = [
        (10, (Some(1e301), Some(299.9))),
        (9_000, (Some(f64::NAN), None)),
        (19_999, (Some(-1e301), Some(-0.0))),
        (20_100, (None, Some(f32::NAN))),
    ]
    .into();
    correct(&db, &changes);
    model.extend(changes);
    verify(&db, &model).await;
    db.compact(T).unwrap();
    drop(db);
    let db = ChunkDb::open(path).unwrap();
    verify(&db, &model).await;
}

#[tokio::test]
async fn numeric_literals_are_compared_exactly_or_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path().to_str().unwrap());
    let model: BTreeMap<i64, Row> = [
        (1, (Some(80.0), Some(0.1))),
        (2, (Some(9_007_199_254_740_992.0), Some(80.0))),
        (3, (Some(f64::NAN), None)),
    ]
    .into();
    db.insert(T, &batch(&model)).unwrap();
    let count = |filter: Filter| db.select_all(T).filter(filter).count();
    assert_eq!(count(Filter::eq("wide", 80)).await.unwrap(), 1);
    assert_eq!(count(Filter::gt("wide", 79.5)).await.unwrap(), 2);
    assert_eq!(count(Filter::lte("wide", f64::INFINITY)).await.unwrap(), 2);
    assert_eq!(count(Filter::eq("wide", 1u64 << 53)).await.unwrap(), 1);
    assert_eq!(count(Filter::eq("narrow", 0.1f32)).await.unwrap(), 1);
    assert_eq!(count(Filter::eq("narrow", 0.1f64)).await.unwrap(), 0);
    let between = Filter::between("wide", 79.5, 81);
    assert_eq!(db.select_all(T).filter(between).count().await.unwrap(), 1);
    // f64 would silently compare with a neighbour of these integers.
    for value in [(1i64 << 53) + 1, i64::MAX, i64::MIN + 1] {
        assert!(count(Filter::eq("wide", value)).await.is_err(), "{value}");
    }
    assert!(count(Filter::eq("wide", u64::MAX)).await.is_err());
    assert!(count(Filter::gt("wide", f64::NAN)).await.is_err());
    assert!(count(Filter::gt("wide", "80")).await.is_err());
    // A fraction cannot be a bound of an integer column.
    assert!(count(Filter::gt("id", 1.5)).await.is_err());
}

#[tokio::test]
async fn float_aggregates_do_not_lose_small_values() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path().to_str().unwrap());
    let q = || db.select_all(T);
    assert_eq!(q().sum_f64("wide").await.unwrap(), 0.0);
    assert_eq!(q().min_f64("wide").await.unwrap(), None);
    let mut rows: BTreeMap<i64, Row> = (0..1000).map(|id| (id, (Some(0.1), Some(0.5)))).collect();
    rows.insert(-2, (Some(1e16), None));
    rows.insert(2000, (Some(-1e16), None));
    db.insert(T, &batch(&rows)).unwrap();
    assert!((q().sum_f64("wide").await.unwrap() - 100.0).abs() < 1e-9);
    assert_eq!(q().sum_f64("narrow").await.unwrap(), 500.0);
    assert_eq!(q().avg("narrow").await.unwrap(), 0.5);
    // Integer columns are accepted as well, and stay exact with `sum`.
    assert_eq!(q().sum_f64("id").await.unwrap(), 501_498.0);
    assert_eq!(q().max_f64("id").await.unwrap(), Some(2000.0));
    assert_eq!(q().sum("id").await.unwrap(), 501_498);
    let error = q().sum("wide").await.unwrap_err().to_string();
    assert!(error.contains("sum_f64"), "{error}");

    let limits = [(3000, (Some(f64::MAX), None)), (3001, (Some(f64::INFINITY), None))].into();
    db.insert(T, &batch(&limits)).unwrap();
    assert_eq!(q().sum_f64("wide").await.unwrap(), f64::INFINITY);
    let nan = [(3002, (Some(f64::NAN), None))].into();
    db.insert(T, &batch(&nan)).unwrap();
    assert!(q().sum_f64("wide").await.unwrap().is_nan());
    assert!(q().max_f64("wide").await.unwrap().unwrap().is_nan());
    let valid = Filter::lte("wide", f64::INFINITY);
    assert_eq!(q().filter(valid).min_f64("wide").await.unwrap(), Some(-1e16));
    let values = q().execute().await.unwrap();
    let nans = values.iter().flat_map(|b| b["wide"].as_primitive::<Float64Type>().values().to_vec());
    assert_eq!(nans.filter(|v| v.is_nan()).count(), 1);
}

#[tokio::test]
async fn the_average_of_very_large_numbers_is_not_infinite() {
    let max = f64::MAX;
    let inf = f64::INFINITY;
    for (values, sum, average) in [
        (vec![1e308; 3], inf, 1e308),
        (vec![max; 7], inf, max),
        (vec![-max; 7], -inf, -max),
        (vec![max, -max, max, -max], 0.0, 0.0),
        (vec![1e308, 1e308, -1e308, -4e307], 6e307, 1.5e307),
        (vec![1e308, 1e308, -1e308, -1e308, 8.0], 8.0, 1.6),
        (vec![max, 9.9e291, 9.9e291], inf, max / 3.0),
        (vec![max, inf], inf, inf),
        (vec![inf, 1.0], inf, inf),
        (vec![5e-324; 4], 2e-323, 5e-324),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path().to_str().unwrap());
        let rows = (0..).zip(&values).map(|(id, value)| (id, (Some(*value), None))).collect();
        db.insert(T, &batch(&rows)).unwrap();
        let q = || db.select_all(T);
        assert_eq!(q().sum_f64("wide").await.unwrap(), sum, "{values:?}");
        assert_eq!(q().avg("wide").await.unwrap(), average, "{values:?}");
    }
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path().to_str().unwrap());
    let rows = [(0, (Some(f64::INFINITY), None)), (1, (Some(f64::NEG_INFINITY), None))].into();
    db.insert(T, &batch(&rows)).unwrap();
    assert!(db.select_all(T).avg("wide").await.unwrap().is_nan());
}
