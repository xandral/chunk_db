//! Predicates must not discard updated rows or leave incomplete entries in the shared cache.
use arrow::array::{Int64Array, UInt64Array};
use chunk_db::{
    partitioning::i64_to_ordered_u64 as rid, ChunkDb, Filter, RecordBatch, TableBuilder,
};
use std::collections::btree_map::Entry;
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

/// Overwrite the values of one row group, so that reading them fails. Writers
/// still find its row IDs.
fn damage_group(dir: &tempfile::TempDir, db: &ChunkDb, group: usize) {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use std::io::{Seek, SeekFrom, Write};
    let files = db.live_chunk_files(TABLE).unwrap();
    assert_eq!(files.len(), 1);
    let path = dir.path().join(TABLE).join("chunks").join(&files[0]);
    let reader = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
    let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    for column in &reader.metadata().row_group(group).columns()[1..] {
        let (start, length) = column.byte_range();
        file.seek(SeekFrom::Start(start)).unwrap();
        file.write_all(&vec![0xff; length as usize]).unwrap();
    }
}

#[tokio::test]
async fn a_correction_adds_only_its_own_row_group_to_a_filtered_read() {
    let dir = tempfile::tempdir().unwrap();
    // Four row groups: IDs from 0, 8192, 16384 and 24576.
    let db = setup(&dir, 32_768, false);
    damage_group(&dir, &db, 1);
    update(&db, 20_000, -7);
    db.delete_rows(TABLE, &[rid(9_000)]).unwrap();
    let count = |filter: Vec<Filter>| db.select_all(TABLE).filter(filter).count();
    // The corrected value is found although its group holds larger ones.
    assert_eq!(count(vec![Filter::lte("v", 100)]).await.unwrap(), 11);
    let window = Filter::between("id", 30_000, 30_009);
    let rows = db.select_all(TABLE).filter(window.clone()).execute();
    let rows = rows.await.unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
    // Any other read needs the damaged group, including the full cell that a
    // filtered read must not have cached.
    assert!(db.select_all(TABLE).execute().await.is_err());
    assert!(count(Filter::between("id", 9_001, 9_002)).await.is_err());
    // A correction in the damaged group matters only to the filters that its
    // new values satisfy.
    update(&db, 9_001, 5);
    assert_eq!(count(window).await.unwrap(), 10);
    assert!(count(vec![Filter::lte("v", 100)]).await.is_err());
}

#[tokio::test]
async fn filtered_reads_with_pending_changes_match_a_row_model() {
    for split_columns in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let n = 20_000;
        let db = setup(&dir, n, split_columns);
        let mut model: std::collections::BTreeMap<i64, i64> =
            (0..n).map(|id| (id, 10 * (id + 1))).collect();
        let mut state = 5u64;
        let mut next = |n: i64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as i64 % n
        };
        for step in 0..32 {
            let id = next(n);
            if let Entry::Occupied(mut row) = model.entry(id) {
                if step % 4 == 0 {
                    db.delete_rows(TABLE, &[rid(id)]).unwrap();
                    row.remove();
                } else {
                    let value = 10 * next(n + 2_000) - 10_000;
                    update(&db, id, value);
                    row.insert(value);
                }
            }
            let (low, high) = (10 * next(n) - 10_000, 10 * next(n));
            let first = next(n);
            let filters = [
                Filter::between("v", low, low + 5_000),
                vec![Filter::gt("v", high)],
                vec![Filter::lt("v", low), Filter::gte("id", first)],
                Filter::between("id", first, first + 50),
                vec![Filter::eq("v", 10 * (id + 1))],
            ];
            for filter in filters {
                let holds = |id: i64, v: i64| {
                    filter.iter().all(|f| {
                        let chunk_db::FilterValue::Int(bound) = f.value else {
                            unreachable!()
                        };
                        let value = if f.column == "id" { id } else { v };
                        match f.op {
                            chunk_db::FilterOp::Eq => value == bound,
                            chunk_db::FilterOp::Gt => value > bound,
                            chunk_db::FilterOp::GtEq => value >= bound,
                            chunk_db::FilterOp::Lt => value < bound,
                            chunk_db::FilterOp::LtEq => value <= bound,
                            chunk_db::FilterOp::NotEq => value != bound,
                        }
                    })
                };
                let expected: Vec<_> = model
                    .iter()
                    .map(|(id, v)| (*id, *v))
                    .filter(|(id, v)| holds(*id, *v))
                    .collect();
                // SELECT * can use the cache, a projection never does.
                for query in [db.select_all(TABLE), db.select(&["v", "id"]).from(TABLE)] {
                    let mut found = Vec::new();
                    for batch in query.filter(filter.clone()).execute().await.unwrap() {
                        let column = |name: &str| {
                            let column = batch[name].as_any().downcast_ref::<Int64Array>();
                            column.unwrap().values().to_vec()
                        };
                        found.extend(column("id").into_iter().zip(column("v")));
                    }
                    found.sort_unstable();
                    assert_eq!(found, expected, "step {step}: {filter:?}");
                }
            }
            if step % 8 == 7 {
                assert_eq!(db.select_all(TABLE).count().await.unwrap(), model.len() as i64);
                let sum: i64 = model.values().sum();
                assert_eq!(db.select_all(TABLE).sum("v").await.unwrap(), sum);
            }
            if step == 20 {
                db.compact(TABLE).unwrap();
            }
        }
    }
}
