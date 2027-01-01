//! Check key lookups against explicit expected rows, including multiplicity.
use arrow::array::{Array, ArrayRef, AsArray, Int64Array, UInt64Array};
use arrow::datatypes::{Int64Type, UInt64Type};
use chunk_db::{
    partitioning::i64_to_ordered_u64 as key, ChunkDb, DirectExecutor, Filter, RecordBatch,
    TableBuilder,
};
use std::sync::Arc;
use std::time::Duration;

const T: &str = "samples";
type Row = (i64, i64, Option<i64>);

fn setup(path: &str) -> ChunkDb {
    let mut db = ChunkDb::open(path).unwrap();
    let table = TableBuilder::new(T, path)
        .add_primary_key("tick", "Int64")
        .add_column("a", "Int64", false)
        .add_column("b", "Int64", true)
        .add_column_group(vec!["b"])
        .add_column_group(vec!["tick", "a"])
        .chunk_rows(32_768);
    db.create_table(table.build()).unwrap();
    db
}

fn batch(rows: &[Row]) -> RecordBatch {
    let ids = UInt64Array::from_iter_values(rows.iter().map(|r| key(r.0)));
    let tick = Int64Array::from_iter_values(rows.iter().map(|r| r.0));
    let a = Int64Array::from_iter_values(rows.iter().map(|r| r.1));
    let b = Int64Array::from_iter(rows.iter().map(|r| r.2));
    RecordBatch::try_from_iter_with_nullable([
        ("__row_id", Arc::new(ids) as ArrayRef, false),
        ("tick", Arc::new(tick) as ArrayRef, false),
        ("a", Arc::new(a) as ArrayRef, false),
        ("b", Arc::new(b) as ArrayRef, true),
    ])
    .unwrap()
}

fn rows(parts: Vec<RecordBatch>) -> Vec<Row> {
    let mut found = Vec::new();
    for part in parts {
        let tick = part["tick"].as_primitive::<Int64Type>();
        let a = part["a"].as_primitive::<Int64Type>();
        let b = part["b"].as_primitive::<Int64Type>();
        assert_eq!((tick.null_count(), a.null_count()), (0, 0));
        for i in 0..part.num_rows() {
            if let Some(ids) = part.column_by_name("__row_id") {
                assert!(ids.is_valid(i));
                assert_eq!(
                    ids.as_primitive::<UInt64Type>().value(i),
                    key(tick.value(i))
                );
            }
            found.push((tick.value(i), a.value(i), b.is_valid(i).then(|| b.value(i))));
        }
    }
    found.sort_unstable();
    found
}

async fn lookup(view: &DirectExecutor, lo: i64, hi: i64) -> Vec<Row> {
    let filters = if lo == hi {
        vec![Filter::eq("tick", lo)]
    } else {
        Filter::between("tick", lo, hi)
    };
    rows(view.execute(&filters, None, None).await.unwrap())
}

#[tokio::test]
async fn covered_disk_range_respects_newer_updates_deletes_and_reused_ids() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let db = setup(path);
    db.insert(T, &batch(&[(3, 3, None), (1, 1, None), (2, 2, None)]))
        .unwrap();
    let before = db.create_executor(T).unwrap();
    let covered = [(1, 10, Some(11)), (2, 20, Some(22)), (3, 30, None)];
    db.update_rows(T, &batch(&[covered[2], covered[0], covered[1]]))
        .unwrap();
    let first = db.create_executor(T).unwrap();
    db.update_rows(T, &batch(&[(2, 200, None)])).unwrap();
    db.delete_rows(T, &[key(1)]).unwrap();
    let deleted = db.create_executor(T).unwrap();
    db.insert_buffered(T, &batch(&[(1, 100, Some(101))]))
        .unwrap();
    // One transaction writes a buffered and a materialized row.
    let latest = [(1, 111, None), (2, 222, Some(223)), covered[2]];
    db.update_rows(T, &batch(&[latest[1], latest[0]])).unwrap();
    let current = db.create_executor(T).unwrap();
    assert_eq!(lookup(&current, 1, 3).await, latest);
    assert_eq!(lookup(&current, 1, 1).await, [latest[0]]);
    assert!(lookup(&deleted, 1, 1).await.is_empty());
    assert_eq!(lookup(&deleted, 1, 3).await, [(2, 200, None), covered[2]]);
    assert_eq!(lookup(&first, 1, 3).await, covered);
    assert_eq!(lookup(&before, 2, 2).await, [(2, 2, None)]);
    drop((current, deleted, first, before, db));

    let db = ChunkDb::open(path).unwrap();
    let recovered = db.create_executor(T).unwrap();
    assert_eq!(lookup(&recovered, 1, 3).await, latest);
    db.compact(T).unwrap();
    db.delete_rows(T, &[key(2)]).unwrap();
    db.compact(T).unwrap();
    db.collect_garbage(T, Duration::ZERO).unwrap();
    assert_eq!(lookup(&recovered, 2, 2).await, [latest[1]]);
    drop((recovered, db));
    let db = ChunkDb::open(path).unwrap();
    assert_eq!(
        lookup(&db.create_executor(T).unwrap(), 1, 3).await,
        [latest[0], latest[2]]
    );
}

#[tokio::test]
async fn unordered_hot_entries_keep_middle_keys_and_later_tombstones() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let db = setup(path);
    db.insert_buffered(T, &batch(&[(-5, 5, None), (-7, 7, None)]))
        .unwrap();
    // Both endpoints are outside [4, 6]. Only interior rows cover it.
    let hot = [(4, 40, None), (5, 50, Some(51)), (6, 60, Some(61))];
    db.insert_buffered(
        T,
        &batch(&[(90, 90, None), hot[2], hot[0], hot[1], (91, 91, None)]),
    )
    .unwrap();
    db.insert_buffered(T, &batch(&[(100, 1, None), (101, 2, None)]))
        .unwrap();
    let old = db.create_executor(T).unwrap();
    assert_eq!(lookup(&old, 4, 6).await, hot);
    db.update_rows(T, &batch(&[(100, 8, None), (5, 500, None), (101, 9, None)]))
        .unwrap();
    db.update_rows(T, &batch(&[(5, 501, Some(502))])).unwrap();
    db.delete_rows(T, &[key(91), key(4), key(90)]).unwrap();
    let expected = [(5, 501, Some(502)), hot[2]];
    let view = db.create_executor(T).unwrap();
    assert_eq!(lookup(&view, 4, 6).await, expected);
    assert!(lookup(&view, 4, 4).await.is_empty());
    assert_eq!(lookup(&view, 5, 5).await, [expected[0]]);
    assert_eq!(lookup(&old, 5, 5).await, [hot[1]]);
    drop((view, old, db));
    let db = ChunkDb::open(path).unwrap();
    assert_eq!(
        lookup(&db.create_executor(T).unwrap(), 4, 6).await,
        expected
    );
    assert_eq!(db.select_all(T).count().await.unwrap(), 6);
}

#[tokio::test]
async fn bounds_and_patch_length_do_not_prove_coverage() {
    let dir = tempfile::tempdir().unwrap();
    let db = setup(dir.path().to_str().unwrap());
    let base = [(6, 6, None), (7, 7, None), (8, 8, None)];
    db.insert(
        T,
        &batch(&[base[2], (9, 9, None), base[0], (5, 5, None), base[1]]),
    )
    .unwrap();
    // Three rows span [6, 8], but only 7 has a pending value in that interval.
    db.update_rows(
        T,
        &batch(&[(5, 50, None), (7, 70, Some(71)), (9, 90, None)]),
    )
    .unwrap();
    let view = db.create_executor(T).unwrap();
    assert_eq!(
        lookup(&view, 6, 8).await,
        [base[0], (7, 70, Some(71)), base[2]]
    );
    assert_eq!(lookup(&view, 6, 6).await, [base[0]]);
    assert!(lookup(&view, 8, 6).await.is_empty());
    assert_eq!(db.select_all(T).sum("a").await.unwrap(), 224);
}

#[tokio::test]
async fn residual_filters_see_current_values_before_final_projection() {
    for buffered in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = setup(dir.path().to_str().unwrap());
        let initial = batch(&[(3, 9, Some(99)), (1, 8, None), (2, 7, Some(88))]);
        if buffered {
            db.insert_buffered(T, &initial).unwrap();
        } else {
            db.insert(T, &initial).unwrap();
        }
        db.update_rows(
            T,
            &batch(&[(2, 20, None), (3, 30, Some(2)), (1, 10, Some(100))]),
        )
        .unwrap();
        // The PK and one residual column are not projected. NULL OR TRUE is TRUE.
        let parts = db
            .select(&["b", "__row_id"])
            .from(T)
            .filter(Filter::between("tick", 1, 3))
            .filter(Filter::gt("b", 50).or(Filter::eq("a", 20)))
            .execute()
            .await
            .unwrap();
        let mut found = Vec::new();
        for part in parts {
            assert_eq!(part.num_columns(), 2);
            assert_eq!(part.schema().field(0).name(), "b");
            assert_eq!(part.schema().field(1).name(), "__row_id");
            let b = part.column(0).as_primitive::<Int64Type>();
            let ids = part.column(1).as_primitive::<UInt64Type>();
            for i in 0..part.num_rows() {
                found.push((ids.value(i), b.is_valid(i).then(|| b.value(i))));
            }
        }
        found.sort_unstable();
        assert_eq!(found, [(key(1), Some(100)), (key(2), None)]);
        let missing = db
            .select(&["a"])
            .from(T)
            .filter(Filter::eq("tick", 2))
            .filter(Filter::eq("b", 88))
            .execute()
            .await
            .unwrap();
        assert_eq!(missing.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
        assert!(missing
            .iter()
            .all(|b| b.num_columns() == 1 && b.schema().field(0).name() == "a"));
        let union = db
            .select(&["b", "tick", "a"])
            .from(T)
            .filter(Filter::eq("tick", 1).or(Filter::eq("a", 30)))
            .execute()
            .await
            .unwrap();
        assert_eq!(rows(union), [(1, 10, Some(100)), (3, 30, Some(2))]);
        assert!(db
            .select(&["missing"])
            .from(T)
            .filter(Filter::eq("tick", 1))
            .execute()
            .await
            .is_err());
    }
}

#[tokio::test]
async fn signed_edges_and_cross_bucket_ranges_do_not_wrap() {
    let dir = tempfile::tempdir().unwrap();
    let db = setup(dir.path().to_str().unwrap());
    let min = i64::MIN;
    let max = i64::MAX;
    let expected = [(min, 1, None), (-1, 2, None), (0, 3, None), (max, 4, None)];
    db.insert_buffered(
        T,
        &batch(&[expected[2], expected[3], expected[0], expected[1]]),
    )
    .unwrap();
    let view = db.create_executor(T).unwrap();
    assert_eq!(lookup(&view, min, max).await, expected);
    assert_eq!(lookup(&view, min, min).await, [expected[0]]);
    assert_eq!(lookup(&view, max, max).await, [expected[3]]);
    assert_eq!(lookup(&view, -1, 0).await, expected[1..3]);
    for impossible in [Filter::lt("tick", min), Filter::gt("tick", max)] {
        assert_eq!(
            db.select_all(T).filter(impossible).count().await.unwrap(),
            0
        );
    }
}

#[tokio::test]
async fn raw_disk_update_without_a_base_row_is_not_an_insert_after_replay() {
    use chunk_db::write::PatchOp;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let db = setup(path);
    db.insert(T, &batch(&[(1, 10, None), (3, 30, None)]))
        .unwrap();
    let cell = format!("patch:{T}:0:{}", key(2) / 32_768);
    db.patch_log()
        .record(
            cell.as_bytes(),
            100,
            PatchOp::Update(batch(&[(2, 20, Some(21))])),
        )
        .unwrap();

    async fn check(db: &ChunkDb) {
        assert_eq!(db.patch_log().total_entries(), 1);
        for filter in [Filter::eq("tick", 2), Filter::eq("__row_id", key(2))] {
            let parts = db
                .select(&["a"])
                .from(T)
                .filter(filter)
                .execute()
                .await
                .unwrap();
            assert_eq!(parts.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
        }
        assert_eq!(db.select_all(T).sum("a").await.unwrap(), 40);
    }
    check(&db).await;
    drop(db);
    check(&ChunkDb::open(path).unwrap()).await;
}

#[tokio::test]
async fn raw_hot_insert_with_a_mismatched_id_keeps_its_actual_pk_after_replay() {
    use chunk_db::write::PatchOp;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let db = setup(path);
    let source = batch(&[(7, 70, None)]);
    let mut columns = source.columns().to_vec();
    columns[0] = Arc::new(UInt64Array::from(vec![key(99)]));
    let raw = RecordBatch::try_new(source.schema(), columns).unwrap();
    db.patch_log()
        .record(b"hot:samples", 100, PatchOp::Insert(raw))
        .unwrap();

    async fn check(db: &ChunkDb) {
        assert_eq!(db.patch_log().total_entries(), 1);
        for filter in [Filter::eq("tick", 7), Filter::eq("__row_id", key(99))] {
            let parts = db
                .select(&["tick", "__row_id", "a"])
                .from(T)
                .filter(filter)
                .execute()
                .await
                .unwrap();
            let mut found = Vec::new();
            for part in parts {
                for i in 0..part.num_rows() {
                    found.push((
                        part["tick"].as_primitive::<Int64Type>().value(i),
                        part["__row_id"].as_primitive::<UInt64Type>().value(i),
                        part["a"].as_primitive::<Int64Type>().value(i),
                    ));
                }
            }
            assert_eq!(found, [(7, key(99), 70)]);
        }
        assert_eq!(
            db.select_all(T)
                .filter(Filter::eq("tick", 99))
                .count()
                .await
                .unwrap(),
            0
        );
    }
    check(&db).await;
    drop(db);
    check(&ChunkDb::open(path).unwrap()).await;
}

#[tokio::test]
async fn a_valid_update_does_not_hide_another_legacy_row_with_the_same_pk() {
    use parquet::arrow::ArrowWriter;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let seed = batch(&[(7, 70, Some(71)), (9, 90, None)]);
    let file = {
        let mut db = ChunkDb::open(path).unwrap();
        let table = TableBuilder::new(T, path)
            .add_primary_key("tick", "Int64")
            .add_column("a", "Int64", false)
            .add_column("b", "Int64", true)
            .add_column_group(vec!["tick", "a", "b"])
            .chunk_rows(32_768);
        db.create_table(table.build()).unwrap();
        db.insert(T, &seed).unwrap();
        let files = db.live_chunk_files(T).unwrap();
        assert_eq!(files.len(), 1);
        dir.path().join(T).join("chunks").join(&files[0])
    };

    // Simulate an older file with distinct stored IDs but identical tick values.
    // Only the first ID agrees with the primary key mapping.
    let mut columns = seed.columns().to_vec();
    columns[1] = Arc::new(Int64Array::from(vec![7, 7]));
    let legacy = RecordBatch::try_new(seed.schema(), columns).unwrap();
    let output = std::fs::File::create(file).unwrap();
    let mut writer = ArrowWriter::try_new(output, legacy.schema(), None).unwrap();
    writer.write(&legacy).unwrap();
    writer.close().unwrap();

    let db = ChunkDb::open(path).unwrap();
    db.update_rows(T, &batch(&[(7, 700, None)])).unwrap();
    let parts = db
        .select(&["a"])
        .from(T)
        .filter(Filter::eq("tick", 7))
        .execute()
        .await
        .unwrap();
    let mut values = Vec::new();
    for part in parts {
        assert_eq!(part.num_columns(), 1);
        let a = part["a"].as_primitive::<Int64Type>();
        assert_eq!(a.null_count(), 0);
        values.extend_from_slice(a.values());
    }
    values.sort_unstable();
    assert_eq!(values, [90, 700]);
}

#[tokio::test]
async fn verified_update_can_answer_alone_but_never_masks_a_partial_change() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    let table = TableBuilder::new(T, path)
        .add_primary_key("tick", "Int64")
        .add_column("a", "Int64", false)
        .add_column("b", "Int64", true)
        .chunk_rows(32_768);
    db.create_table(table.build()).unwrap();
    db.insert(T, &batch(&[(1, 1, None), (2, 2, None), (3, 3, None)]))
        .unwrap();
    let changes = [(1, 10, Some(99)), (2, 20, None), (3, 30, Some(42))];
    db.update_rows(T, &batch(&changes)).unwrap();
    let covered = db.create_executor(T).unwrap();
    db.update_rows(T, &batch(&[(2, 200, None)])).unwrap();
    let partial = db.create_executor(T).unwrap();
    db.delete_rows(T, &[key(3)]).unwrap();
    let deleted = db.create_executor(T).unwrap();

    // Make any attempt to read the base visible, with no change to the catalog.
    let files = db.live_chunk_files(T).unwrap();
    assert_eq!(files.len(), 1);
    let file = dir.path().join(T).join("chunks").join(&files[0]);
    let held = dir.path().join("held.parquet");
    std::fs::rename(&file, &held).unwrap();
    assert_eq!(lookup(&covered, 1, 3).await, changes);
    assert_eq!(lookup(&partial, 2, 2).await, [(2, 200, None)]);
    let mut filters = Filter::between("tick", 1, 3);
    filters.push(Filter::gt("a", 20));
    let cols = ["b".to_string()];
    let parts = covered.execute(&filters, None, Some(&cols)).await.unwrap();
    assert_eq!(parts.len(), 1);
    assert_eq!((parts[0].num_columns(), parts[0].num_rows()), (1, 1));
    assert_eq!(parts[0]["b"].as_primitive::<Int64Type>().value(0), 42);
    for view in [&partial, &deleted] {
        assert!(view.execute(&filters, None, Some(&cols)).await.is_err());
    }
    std::fs::rename(held, file).unwrap();
    assert_eq!(lookup(&deleted, 1, 3).await, [changes[0], (2, 200, None)]);
}
