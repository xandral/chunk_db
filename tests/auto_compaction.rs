//! Background compaction through the public API, without any async runtime.
use arrow::array::{ArrayRef, Int64Array, UInt64Array};
use chunk_db::write::AutoCompactionConfig;
use chunk_db::{ChunkDb, RecordBatch, TableBuilder};
use futures::executor::block_on;
use std::sync::Arc;
use std::time::{Duration, Instant};

const T: &str = "t";

fn batch(id: i64, value: i64) -> RecordBatch {
    RecordBatch::try_from_iter([
        ("__row_id", Arc::new(UInt64Array::from(vec![id as u64 ^ (1 << 63)])) as ArrayRef),
        ("id", Arc::new(Int64Array::from(vec![id])) as ArrayRef),
        ("v", Arc::new(Int64Array::from(vec![value])) as ArrayRef),
    ])
    .unwrap()
}

fn create(path: &str) -> ChunkDb {
    let mut db = ChunkDb::open(path).unwrap();
    let table = TableBuilder::new(T, path)
        .add_column("id", "Int64", false)
        .add_column("v", "Int64", false)
        .with_primary_key_as_row_id("id");
    db.create_table(table.build()).unwrap();
    db.insert(T, &batch(1, 0)).unwrap();
    db
}

fn every(check_interval: Duration) -> AutoCompactionConfig {
    AutoCompactionConfig { max_patches_per_chunk: 1, max_total_patches: 1, check_interval }
}

fn until_compacted(db: &ChunkDb) {
    let start = Instant::now();
    while db.patch_log().total_entries() > 0 {
        assert!(start.elapsed() < Duration::from_secs(20), "not compacted");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn it_runs_without_a_runtime_and_survives_its_handle() {
    let dir = tempfile::tempdir().unwrap();
    let db = create(dir.path().to_str().unwrap());
    let handle = db.start_auto_compaction(T, every(Duration::from_secs(3600)));
    db.update_rows(T, &batch(1, 7)).unwrap();
    handle.trigger_now();
    until_compacted(&db);
    assert!(handle.is_running());
    block_on(handle.shutdown());

    drop(db.start_auto_compaction(T, every(Duration::from_millis(5))));
    db.update_rows(T, &batch(1, 8)).unwrap();
    until_compacted(&db);
    assert_eq!(block_on(db.select_all(T).sum("v")).unwrap() as i64, 8);
}

#[test]
fn closing_the_database_stops_it_and_releases_the_directory() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = create(path);
    for value in 1..=15 {
        let handle = db.start_auto_compaction(T, every(Duration::from_secs(3600)));
        db.update_rows(T, &batch(1, value)).unwrap();
        handle.trigger_now();
        // At any point of the compaction that may have just started.
        std::thread::sleep(Duration::from_millis(value as u64));
        drop(db);
        assert!(!handle.is_running());
        db = ChunkDb::open(path).unwrap();
        assert_eq!(block_on(db.select_all(T).sum("v")).unwrap() as i64, value);
        handle.trigger_now();
        block_on(handle.shutdown());
    }
}

#[test]
fn an_unknown_table_is_reported_by_the_handle() {
    let dir = tempfile::tempdir().unwrap();
    let db = create(dir.path().to_str().unwrap());
    let handle = db.start_auto_compaction("missing", every(Duration::ZERO));
    assert!(!handle.is_running());
    assert!(handle.last_error().unwrap().contains("missing"));
    block_on(handle.shutdown());
}
