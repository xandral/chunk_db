//! Predicates must not discard updated rows or leave incomplete entries in the shared cache.
use arrow::array::{Int64Array, UInt64Array};
use chunk_db::{
    partitioning::i64_to_ordered_u64 as rid, ChunkDb, Filter, RecordBatch, TableBuilder,
};
use std::sync::Arc;

const TABLE: &str = "samples";

fn setup(dir: &tempfile::TempDir, n: i64, split_columns: bool) -> ChunkDb {
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    let mut table = TableBuilder::new(TABLE, path)
        .add_column("id", "Int64", false)
        .add_column("v", "Int64", false)
        .with_primary_key_as_row_id("id")
        .chunk_rows(u64::MAX);
    if split_columns {
        table = table
            .add_column_group(vec!["id"])
            .add_column_group(vec!["v"]);
    }
    db.create_table(table.build()).unwrap();
    let base = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from_iter_values(0..n)) as _),
        (
            "v",
            Arc::new(Int64Array::from_iter_values((1..=n).map(|i| 10 * i))) as _,
        ),
    ])
    .unwrap();
    db.insert(TABLE, &base).unwrap();
    db
}

fn update(db: &ChunkDb, id: i64, value: i64) {
    let patch = RecordBatch::try_from_iter([
        ("__row_id", Arc::new(UInt64Array::from(vec![rid(id)])) as _),
        ("id", Arc::new(Int64Array::from(vec![id])) as _),
        ("v", Arc::new(Int64Array::from(vec![value])) as _),
    ])
    .unwrap();
    db.update_rows(TABLE, &patch).unwrap();
}

#[tokio::test]
async fn predicate_finds_new_maximum_before_and_after_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let db = setup(&dir, 2, false);
    update(&db, 0, 35);
    let matches = || db.select_all(TABLE).filter(Filter::eq("v", 35i64));
    let before = matches().count().await.unwrap();
    db.compact(TABLE).unwrap();
    let after = matches().count().await.unwrap();
    assert_eq!((before, after), (1, 1));
}

#[tokio::test]
async fn empty_filter_does_not_cache_an_empty_cell() {
    let dir = tempfile::tempdir().unwrap();
    let db = setup(&dir, 2, false);
    update(&db, 0, 11);
    // Execute SELECT * so this scan is eligible for the full-width cache.
    let rows = db
        .select_all(TABLE)
        .filter(Filter::eq("v", 999i64))
        .execute()
        .await
        .unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    assert_eq!(db.select_all(TABLE).count().await.unwrap(), 2);
    assert_eq!(db.select_all(TABLE).sum("v").await.unwrap(), 31);
}

#[tokio::test]
async fn nonempty_filter_does_not_cache_a_single_row_group_after_delete() {
    let dir = tempfile::tempdir().unwrap();
    // One file, two sorted row groups. Only the last one matches.
    let db = setup(&dir, 8193, false);
    db.delete_rows(TABLE, &[rid(0)]).unwrap();
    let last = db
        .select_all(TABLE)
        .filter(Filter::eq("v", 81930i64))
        .execute()
        .await
        .unwrap();
    assert_eq!(last.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(db.select_all(TABLE).count().await.unwrap(), 8192);
}

#[tokio::test]
async fn filter_in_another_column_group_uses_the_updated_value() {
    let dir = tempfile::tempdir().unwrap();
    let db = setup(&dir, 2, true);
    update(&db, 1, 101);
    let batches = db
        .select(&["id"])
        .from(TABLE)
        .filter(Filter::eq("v", 101i64))
        .execute()
        .await
        .unwrap();
    let mut ids = Vec::new();
    for batch in batches {
        let id = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        ids.extend_from_slice(id.values());
    }
    assert_eq!(ids, vec![1]);
}
