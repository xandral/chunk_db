//! Public-API regression tests. Expected rows come from the input, with
//! multiplicity, independent of the engine's own filters and aggregates.
use arrow::array::{Array, ArrayRef, Float64Array, Int32Array, Int64Array, UInt64Array};
use chunk_db::{
    partitioning::i64_to_ordered_u64 as key, ChunkDb, CompositeFilter, DirectExecutor, Filter,
    RecordBatch, TableBuilder,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Barrier};
use std::time::Duration;

const T: &str = "events";
type Row = (i64, i64, Option<i64>);

fn table(root: &str) -> TableBuilder {
    TableBuilder::new(T, root)
        .add_column("id", "Int64", false)
        .add_column("sensor", "Int64", false)
        .add_column("value", "Int64", true)
        .with_primary_key_as_row_id("id")
        .add_column_group(vec!["value"])
        .add_column_group(vec!["sensor", "id"])
        .add_range_dimension("sensor", 16)
        .chunk_rows(32)
}

fn batch(rows: &[Row]) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "__row_id",
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| key(r.0)))) as ArrayRef,
        ),
        (
            "id",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))) as _,
        ),
        (
            "sensor",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))) as _,
        ),
        (
            "value",
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )) as _,
        ),
    ])
    .unwrap()
}

fn rows(batches: Vec<RecordBatch>) -> Vec<Row> {
    let mut result = vec![];
    for b in batches {
        let col = |name| {
            b.column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
        };
        let v = col("value");
        for i in 0..b.num_rows() {
            result.push((
                col("id").value(i),
                col("sensor").value(i),
                v.is_valid(i).then(|| v.value(i)),
            ));
        }
    }
    result.sort_unstable();
    result
}

async fn snapshot(executor: &DirectExecutor) -> Vec<Row> {
    rows(executor.execute(&[], None, None).await.unwrap())
}

async fn verify(db: &ChunkDb, expected: &[Row]) {
    for _ in 0..2 {
        assert_eq!(rows(db.select_all(T).execute().await.unwrap()), expected);
    }
    let ids = db.select(&["__row_id"]).from(T).execute().await.unwrap();
    let mut actual: Vec<_> = ids
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    actual.sort_unstable();
    assert_eq!(
        actual,
        expected.iter().map(|r| key(r.0)).collect::<Vec<_>>()
    );

    let expr = Filter::gte("value", 8).or(Filter::lt("sensor", 2));
    let selected: Vec<_> = expected
        .iter()
        .copied()
        .filter(|r| r.2.is_some_and(|v| v >= 8) || r.1 < 2)
        .collect();
    let query = || db.select_all(T).filter(expr.clone());
    assert_eq!(rows(query().execute().await.unwrap()), selected);
    let valid: Vec<_> = selected.iter().filter_map(|row| row.2).collect();
    let sum = valid.iter().sum::<i64>();
    assert_eq!(query().count().await.unwrap(), selected.len() as i64);
    assert_eq!(query().sum("value").await.unwrap(), sum);
    assert_eq!(
        query().avg("value").await.unwrap(),
        sum as f64 / valid.len().max(1) as f64
    );
    assert_eq!(
        query().min("value").await.unwrap(),
        valid.iter().copied().min()
    );
    assert_eq!(
        query().max("value").await.unwrap(),
        valid.iter().copied().max()
    );
    assert_eq!(
        query().limit(2).count().await.unwrap(),
        selected.len().min(2) as i64
    );
    assert_eq!(
        db.select_all(T).limit(2).count().await.unwrap(),
        expected.len().min(2) as i64
    );
}

#[tokio::test]
async fn snapshots_keep_hot_rows_patches_and_files_across_split_compaction_and_gc() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table(path).max_cell_rows(4).build())
        .unwrap();
    let seed = [(0, 0, Some(1)), (1, 1, None), (2, 2, Some(20))];
    db.insert(T, &batch(&seed)).unwrap();
    let initial = db.create_executor(T).unwrap();
    let hot: Vec<_> = (3..16).map(|id| (id, id, Some(id * 2))).collect();
    db.insert_buffered(T, &batch(&hot)).unwrap();
    let buffered = db.create_executor(T).unwrap();
    let mut expected = seed.to_vec();
    expected.extend(hot);
    let at_buffer = expected.clone();
    db.flush_hot_buffer(T).unwrap();
    assert!(db.adaptive_grid_stats(T).unwrap().logical_leaf_cells > 1);
    db.update_rows(T, &batch(&[(0, 0, None), (2, 2, Some(21))]))
        .unwrap();
    expected[0].2 = None;
    expected[2].2 = Some(21);
    let patched = db.create_executor(T).unwrap();
    let at_patch = expected.clone();
    db.delete_rows(T, &[key(1), key(4)]).unwrap();
    expected.retain(|r| r.0 != 1 && r.0 != 4);
    db.compact(T).unwrap();
    db.insert(T, &batch(&[(1, 50, Some(25))])).unwrap();
    expected.insert(1, (1, 50, Some(25)));
    db.collect_garbage(T, Duration::ZERO).unwrap();

    // Cold reads of old snapshots also try to populate the shared cache.
    assert_eq!(snapshot(&buffered).await, at_buffer);
    assert_eq!(snapshot(&initial).await, seed);
    assert_eq!(snapshot(&patched).await, at_patch);
    verify(&db, &expected).await;
    drop((initial, buffered, patched));
    assert!(db.collect_garbage(T, Duration::ZERO).unwrap().files_removed > 0);
    drop(db);
    verify(&ChunkDb::open(path).unwrap(), &expected).await;
}

#[tokio::test]
async fn invalid_batches_leave_no_partial_groups_or_future_actions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table(path).build()).unwrap();
    let base = [(0, 0, Some(10)), (32, 4, Some(7))];
    db.insert(T, &batch(&base)).unwrap();
    let duplicate = batch(&[(1, 0, Some(1)), (1, 40, Some(2))]);
    let wrong = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![2])) as ArrayRef),
        ("sensor", Arc::new(Int64Array::from(vec![1])) as _),
        ("value", Arc::new(Int32Array::from(vec![5])) as _),
    ])
    .unwrap();
    let partial = batch(&base).project(&[0, 1, 2]).unwrap();
    let moved = batch(&[(0, 42, Some(11))]);
    for invalid in [&duplicate, &partial, &wrong, &moved] {
        assert!(db.insert(T, invalid).is_err());
        assert!(db.insert_buffered(T, invalid).is_err());
        assert!(db.update_rows(T, invalid).is_err());
    }
    assert!(db.insert_buffered(T, &batch(&base)).is_err());
    assert!(db.delete_rows(T, &[key(0), key(0)]).is_err());
    assert!(db.delete_rows(T, &[key(0), key(5)]).is_err());
    assert!(db
        .update_rows(T, &batch(&[(0, 0, Some(99)), (5, 1, Some(10))]))
        .is_err());
    assert!(db.create_table(table(path).chunk_rows(1).build()).is_err());
    assert_eq!(db.patch_log().total_entries(), 0);
    verify(&db, &base).await;

    db.delete_rows(T, &[key(0)]).unwrap();
    assert!(db.update_rows(T, &batch(&base)).is_err());
    db.insert_buffered(T, &moved).unwrap();
    assert!(db.insert_buffered(T, &moved).is_err());
    db.insert(T, &batch(&[(5, 2, Some(20))])).unwrap();
    let expected = [(0, 42, Some(11)), (5, 2, Some(20)), (32, 4, Some(7))];
    verify(&db, &expected).await;
    drop(db);
    verify(&ChunkDb::open(path).unwrap(), &expected).await;
}

#[tokio::test]
async fn repeated_changes_match_a_row_model_through_reopen_and_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table(path).build()).unwrap();
    let mut model = BTreeMap::new();
    for id in -4i64..28 {
        model.insert(id, (id, id.rem_euclid(5), (id % 3 != 0).then_some(id)));
    }
    let expected = |m: &BTreeMap<i64, Row>| m.values().copied().collect::<Vec<_>>();
    db.insert_buffered(T, &batch(&expected(&model))).unwrap();
    verify(&db, &expected(&model)).await;
    let mut seed = 127u64;
    for step in 0..64 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let id = (seed >> 40) as i64 % 32 - 4;
        let row = (id, id.rem_euclid(5), (step % 4 != 0).then_some(10 - step));
        if let std::collections::btree_map::Entry::Vacant(slot) = model.entry(id) {
            db.insert(T, &batch(&[row])).unwrap();
            slot.insert(row);
        } else if step % 7 == 0 {
            db.delete_rows(T, &[key(id)]).unwrap();
            model.remove(&id);
        } else {
            db.update_rows(T, &batch(&[row])).unwrap();
            model.insert(id, row);
        }
        if step % 8 == 7 {
            verify(&db, &expected(&model)).await;
        }
        if step % 16 == 15 {
            db.compact(T).unwrap();
            drop(db);
            db = ChunkDb::open(path).unwrap();
            verify(&db, &expected(&model)).await;
        }
    }
}

#[tokio::test]
async fn buffered_rows_can_change_before_reaching_a_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table(path).build()).unwrap();
    db.insert_buffered(T, &batch(&[(1, 1, Some(10)), (2, 2, None)]))
        .unwrap();
    db.insert_buffered(T, &batch(&[(3, 3, Some(30)), (4, 4, Some(40))]))
        .unwrap();
    let before = db.create_executor(T).unwrap();
    db.update_rows(T, &batch(&[(1, 1, None), (4, 5, Some(41))]))
        .unwrap();
    db.update_rows(T, &batch(&[(4, 6, Some(42))])).unwrap();
    db.delete_rows(T, &[key(2)]).unwrap();
    let expected = [(1, 1, None), (3, 3, Some(30)), (4, 6, Some(42))];
    verify(&db, &expected).await;

    // Rejected calls name a row that is gone, absent or in another cell. None
    // of their other rows may change.
    for invalid in [(2, 2, Some(0)), (9, 9, Some(0)), (4, 20, Some(0))] {
        assert!(db
            .update_rows(T, &batch(&[(3, 3, Some(-1)), invalid]))
            .is_err());
    }
    assert!(db.delete_rows(T, &[key(3), key(2)]).is_err());
    verify(&db, &expected).await;
    assert!(db.live_chunk_files(T).unwrap().is_empty());
    assert_eq!(
        snapshot(&before).await,
        [(1, 1, Some(10)), (2, 2, None), (3, 3, Some(30)), (4, 4, Some(40))]
    );

    drop((before, db));
    let db = ChunkDb::open(path).unwrap();
    verify(&db, &expected).await;
    db.flush_hot_buffer(T).unwrap();
    assert_eq!(db.patch_log().total_entries(), 0);
    verify(&db, &expected).await;

    // The buffer can also become empty before it is flushed.
    db.insert_buffered(T, &batch(&[(7, 7, Some(7))])).unwrap();
    db.delete_rows(T, &[key(7)]).unwrap();
    verify(&db, &expected).await;
    db.flush_hot_buffer(T).unwrap();
    assert_eq!(db.patch_log().total_entries(), 0);
    verify(&db, &expected).await;
}

/// Mixed calls on buffered and materialized rows, including IDs that return
/// in another cell after a delete.
#[tokio::test]
async fn buffered_and_stored_changes_match_a_row_model() {
    for seed in 0..8u64 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut db = ChunkDb::open(path).unwrap();
        let mut config = table(path);
        if seed % 2 == 1 {
            config = config.max_cell_rows(6);
        }
        db.create_table(config.build()).unwrap();
        let mut model: BTreeMap<i64, Row> = BTreeMap::new();
        let mut gone: Vec<i64> = vec![];
        let mut state = seed + 1;
        let mut next = |n: usize| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as usize % n
        };
        for step in 0..160i64 {
            let live: Vec<i64> = model.keys().copied().collect();
            let mut some = |from: &[i64], n: usize| {
                let mut ids: Vec<i64> = (0..n).map(|_| from[next(from.len())]).collect();
                ids.sort_unstable();
                ids.dedup();
                ids
            };
            let action = some(&[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], 1)[0];
            match action {
                0..=3 => {
                    // Every other time, bring back IDs that were deleted.
                    let new: Vec<i64> = (-8..400).filter(|id| !model.contains_key(id)).collect();
                    let from = if step % 2 == 0 && !gone.is_empty() { &gone } else { &new };
                    let rows: Vec<Row> = some(from, 4)
                        .into_iter()
                        .map(|id| (id, id.rem_euclid(5) + 16 * (step % 3), Some(step)))
                        .collect();
                    if action == 0 {
                        db.insert(T, &batch(&rows)).unwrap();
                    } else {
                        db.insert_buffered(T, &batch(&rows)).unwrap();
                    }
                    model.extend(rows.iter().map(|r| (r.0, *r)));
                    gone.retain(|id| !model.contains_key(id));
                }
                4..=7 if !live.is_empty() => {
                    let rows: Vec<Row> = some(&live, 4)
                        .into_iter()
                        .map(|id| {
                            let cell = model[&id].1.div_euclid(16) * 16;
                            (id, cell + step % 16, (step % 5 != 0).then_some(-step))
                        })
                        .collect();
                    db.update_rows(T, &batch(&rows)).unwrap();
                    model.extend(rows.iter().map(|r| (r.0, *r)));
                }
                8..=9 if !live.is_empty() => {
                    let ids = some(&live, 3);
                    db.delete_rows(T, &ids.iter().map(|&id| key(id)).collect::<Vec<_>>())
                        .unwrap();
                    model.retain(|id, _| !ids.contains(id));
                    gone.extend(ids);
                }
                10 => match step % 3 {
                    0 => drop(db.flush_hot_buffer(T).unwrap()),
                    1 => drop(db.compact(T).unwrap()),
                    _ => drop(db.collect_garbage(T, Duration::ZERO).unwrap()),
                },
                _ => {
                    drop(db);
                    db = ChunkDb::open(path).unwrap();
                }
            }
            let expected: Vec<_> = model.values().copied().collect();
            assert_eq!(
                rows(db.select_all(T).execute().await.unwrap()),
                expected,
                "seed {seed}, step {step}"
            );
            if step % 20 == 19 {
                verify(&db, &expected).await;
            }
        }
    }
}

#[tokio::test]
async fn typed_aggregates_extreme_values_and_large_boolean_expressions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(
        TableBuilder::new(T, path)
            .add_column("id", "Int64", false)
            .add_column("small", "Int32", true)
            .add_column("sample", "Float64", true)
            .add_column("counter", "UInt64", false)
            .with_primary_key_as_row_id("id")
            .build(),
    )
    .unwrap();
    let input = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from(vec![i64::MIN, 0, i64::MAX])) as ArrayRef,
        ),
        (
            "small",
            Arc::new(Int32Array::from(vec![Some(1), None, Some(20)])) as _,
        ),
        (
            "sample",
            Arc::new(Float64Array::from(vec![None, Some(1.5), Some(2.5)])) as _,
        ),
        (
            "counter",
            Arc::new(UInt64Array::from(vec![1, 2, u64::MAX])) as _,
        ),
    ])
    .unwrap();
    db.insert(T, &input).unwrap();
    let q = || db.select_all(T);
    assert_eq!(
        q().filter(Filter::gt("id", i64::MAX))
            .count()
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        q().filter(Filter::lt("id", i64::MIN))
            .count()
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        q().filter(Filter::eq("id", i64::MAX))
            .min("id")
            .await
            .unwrap(),
        Some(i64::MAX)
    );
    assert_eq!(
        q().filter(Filter::eq("id", i64::MIN))
            .max("id")
            .await
            .unwrap(),
        Some(i64::MIN)
    );
    assert!(q().sum("sample").await.is_err());
    assert!(q().sum("counter").await.is_err());
    assert!(q().max("counter").await.is_err());
    assert_eq!(q().avg("sample").await.unwrap(), 2.0);
    assert!(q()
        .filter(Filter::eq("missing", 1))
        .execute()
        .await
        .is_err());
    assert!(db.select(&["missing"]).from(T).execute().await.is_err());
    let predicate = Filter::lt("id", 1).or(Filter::gt("small", 2));
    // DNF would require over a billion branches.
    let expression = CompositeFilter::and(vec![predicate; 30]);
    assert_eq!(
        q().filter(expression.clone()).sum("small").await.unwrap(),
        21
    );
    assert_eq!(q().filter(expression).avg("small").await.unwrap(), 10.5);
}

#[tokio::test]
async fn concurrent_updates_never_expose_a_prefix_or_poison_the_cache() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table(path).chunk_rows(1).build()).unwrap();
    let image = |n: i64| (0..16).map(|id| (id, id, Some(n))).collect::<Vec<_>>();
    db.insert(T, &batch(&image(0))).unwrap();
    db.update_rows(T, &batch(&image(0))).unwrap();
    let db = Arc::new(db);
    for n in 1..=8 {
        let before = db.create_executor(T).unwrap();
        let gate = Arc::new(Barrier::new(2));
        let other = gate.clone();
        let writer = db.clone();
        let handle = std::thread::spawn(move || {
            let input = batch(&image(n));
            other.wait();
            writer.update_rows(T, &input).unwrap()
        });
        gate.wait();
        let during = rows(db.select_all(T).execute().await.unwrap());
        handle.join().unwrap();
        assert!(during == image(n - 1) || during == image(n));
        assert_eq!(snapshot(&before).await, image(n - 1));
        assert_eq!(rows(db.select_all(T).execute().await.unwrap()), image(n));
        assert_eq!(db.select_all(T).sum("value").await.unwrap(), 16 * n);
    }
}

#[tokio::test]
async fn a_missing_or_invalid_file_keeps_every_patch_and_catalog_version() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table(path).build()).unwrap();
    db.insert(T, &batch(&[(0, 0, Some(1)), (32, 1, Some(2))]))
        .unwrap();
    let changes = [(0, 0, Some(31)), (32, 1, None)];
    db.update_rows(T, &batch(&changes)).unwrap();
    let live = || {
        let mut files = db.live_chunk_files(T).unwrap();
        files.sort();
        files
    };
    let original = live();
    assert_eq!(original.len(), 4);
    let active = dir.path().join(T).join("chunks").join(&original[2]);
    let backup = dir.path().join("held");
    std::fs::rename(&active, &backup).unwrap();
    assert!(db.compact(T).is_err());
    assert_eq!(live(), original);
    assert_eq!(db.patch_log().total_entries(), 2);
    std::fs::write(&active, b"invalid Parquet").unwrap();
    assert!(db.compact(T).is_err());
    assert_eq!(live(), original);
    assert_eq!(db.patch_log().total_entries(), 2);
    std::fs::rename(&backup, &active).unwrap();
    drop(db);
    let db = ChunkDb::open(path).unwrap();
    verify(&db, &changes).await;
    assert_eq!(db.compact(T).unwrap().chunks_compacted, 4);
    verify(&db, &changes).await;
}

#[tokio::test]
async fn one_sided_ranges_and_relocation_keep_table_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    let old = dir.path().join("old");
    let new = dir.path().join("moved");
    let path = old.to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    for name in [T, "events_z"] {
        db.create_table(
            TableBuilder::new(name, path)
                .add_column("id", "Int64", false)
                .add_column("sensor", "Int64", false)
                .add_column("value", "Int64", true)
                .with_primary_key_as_row_id("id")
                .add_range_dimension("sensor", 16)
                .build(),
        )
        .unwrap();
    }
    db.insert(T, &batch(&[(0, 10, Some(20))])).unwrap();
    db.insert("events_z", &batch(&[(0, -100, Some(1))]))
        .unwrap();
    let old_view = db.create_executor(T).unwrap();
    db.update_rows(T, &batch(&[(0, 15, Some(30))])).unwrap();
    assert_eq!(
        old_view.count(&[Filter::gte("sensor", 14)]).await.unwrap(),
        0
    );
    assert_eq!(
        db.select_all(T)
            .filter(Filter::gte("sensor", 14))
            .count()
            .await
            .unwrap(),
        1
    );
    db.compact(T).unwrap();
    drop((old_view, db));
    std::fs::rename(&old, &new).unwrap();
    let db = ChunkDb::open(new.to_str().unwrap()).unwrap();
    assert_eq!(
        db.select_all(T)
            .filter(Filter::gte("sensor", 14))
            .count()
            .await
            .unwrap(),
        1
    );
    db.insert(T, &batch(&[(1, 16, Some(40))])).unwrap();
    assert!(!old.exists());
    verify(&db, &[(0, 15, Some(30)), (1, 16, Some(40))]).await;
}

#[tokio::test]
async fn automatic_compaction_uses_the_local_threshold_and_reports_retryable_errors() {
    use chunk_db::write::AutoCompactionConfig;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table(path).build()).unwrap();
    db.create_table(
        TableBuilder::new("other", path)
            .add_column("id", "Int64", false)
            .build(),
    )
    .unwrap();
    db.insert(T, &batch(&[(0, 0, Some(1))])).unwrap();
    let change = batch(&[(0, 0, Some(2))]);
    db.update_rows(T, &change).unwrap();
    for _ in 0..3 {
        db.insert_buffered("other", &change.project(&[1]).unwrap())
            .unwrap();
    }
    // A long interval means explicit wakeups alone drive the test.
    let start = || {
        db.start_auto_compaction(
            T,
            AutoCompactionConfig {
                max_patches_per_chunk: 2,
                max_total_patches: 3,
                check_interval: Duration::from_secs(3600),
            },
        )
    };
    let file = dir
        .path()
        .join(T)
        .join("chunks")
        .join(&db.live_chunk_files(T).unwrap()[0]);
    let backup = dir.path().join("held");
    let handle = start();
    handle.trigger_now();
    tokio::time::sleep(Duration::from_millis(50)).await;
    handle.shutdown().await;
    assert_eq!(db.patch_log().total_entries(), 4);
    let handle = start();
    db.update_rows(T, &change).unwrap();
    std::fs::rename(&file, &backup).unwrap();
    handle.trigger_now();
    tokio::time::timeout(Duration::from_secs(5), async {
        while handle.last_error().is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(db.patch_log().total_entries(), 5);
    std::fs::rename(&backup, &file).unwrap();
    handle.trigger_now();
    tokio::time::timeout(Duration::from_secs(5), async {
        while handle.last_error().is_some() || db.patch_log().total_entries() != 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    handle.shutdown().await;
    verify(&db, &[(0, 0, Some(2))]).await;
    assert_eq!(db.select_all("other").count().await.unwrap(), 3);
}

#[tokio::test]
async fn a_failed_stream_flush_reports_the_committed_write_and_retries_once() {
    use chunk_db::write::StreamConfig;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(
        TableBuilder::new(T, path)
            .add_column("id", "Int64", false)
            .with_snowflake_id()
            .build(),
    )
    .unwrap();
    let input = |id| {
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![id])) as ArrayRef)])
            .unwrap()
    };
    db.insert(T, &input(1)).unwrap();
    let file = dir
        .path()
        .join(T)
        .join("chunks")
        .join(&db.live_chunk_files(T).unwrap()[0]);
    let backup = dir.path().join("held");
    std::fs::rename(&file, &backup).unwrap();
    let mut stream = db
        .stream_inserter(T, StreamConfig { buffer_capacity: 1 })
        .unwrap();
    assert!(matches!(
        stream.write(&input(2)),
        Err(chunk_db::ChunkDbError::BufferedCommit { .. })
    ));
    assert_eq!(stream.buffered_rows(), 1);
    assert_eq!(db.patch_log().total_entries(), 1);
    std::fs::rename(&backup, &file).unwrap();
    stream.flush().unwrap();
    drop((stream, db));
    let db = ChunkDb::open(path).unwrap();
    assert_eq!(db.select_all(T).count().await.unwrap(), 2);
    assert_eq!(db.select_all(T).sum("id").await.unwrap(), 3);
}

#[tokio::test]
async fn similar_table_names_remain_independent_with_live_wal_on_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    let names = [T, "events__z", "events:z"];
    for (i, name) in names.into_iter().enumerate() {
        db.create_table(
            TableBuilder::new(name, path)
                .add_column("id", "Int64", false)
                .add_column("sensor", "Int64", false)
                .add_column("value", "Int64", true)
                .with_primary_key_as_row_id("id")
                .build(),
        )
        .unwrap();
        db.insert(name, &batch(&[(0, 0, Some(0))])).unwrap();
        db.update_rows(name, &batch(&[(0, 0, Some(i as i64 + 1))]))
            .unwrap();
    }
    db.compact(T).unwrap();
    assert_eq!(db.patch_log().total_entries(), 2);
    drop(db);
    let db = ChunkDb::open(path).unwrap();
    assert_eq!(db.patch_log().total_entries(), 2);
    for (i, name) in names.into_iter().enumerate() {
        assert_eq!(
            db.select_all(name).sum("value").await.unwrap(),
            i as i64 + 1
        );
        assert_eq!(db.live_chunk_files(name).unwrap().len(), 1);
    }
}
