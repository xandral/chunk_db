//! The log must stay proportional to what is pending, also when some change
//! is never compacted.
use arrow::array::{ArrayRef, Int64Array, UInt64Array};
use chunk_db::{ChunkDb, RecordBatch, TableBuilder};
use futures::executor::block_on;
use std::sync::Arc;

const ROWS: i64 = 16_384;

fn batch(ids: impl Iterator<Item = i64> + Clone, value: i64) -> RecordBatch {
    let keys = ids.clone().map(|id| id as u64 ^ (1 << 63));
    let values = ids.clone().map(|_| value);
    RecordBatch::try_from_iter([
        ("__row_id", Arc::new(UInt64Array::from_iter_values(keys)) as ArrayRef),
        ("id", Arc::new(Int64Array::from_iter_values(ids)) as ArrayRef),
        ("v", Arc::new(Int64Array::from_iter_values(values)) as ArrayRef),
    ])
    .unwrap()
}

#[test]
fn a_pending_correction_does_not_keep_the_log_of_later_flushes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    for table in ["corrected", "stream"] {
        let table = TableBuilder::new(table, path)
            .add_column("id", "Int64", false)
            .add_column("v", "Int64", false)
            .chunk_rows(ROWS as u64)
            .with_primary_key_as_row_id("id");
        db.create_table(table.build()).unwrap();
    }
    db.insert("corrected", &batch(0..10, 1)).unwrap();
    db.update_rows("corrected", &batch(3..4, 5)).unwrap();

    let wal = dir.path().join("wal/patches.wal");
    let size = || std::fs::metadata(&wal).unwrap().len();
    let (mut largest, mut written) = (0, 0);
    for step in 0..40 {
        let before = size();
        db.insert_buffered("stream", &batch(step * ROWS..(step + 1) * ROWS, step)).unwrap();
        written += size() - before;
        largest = largest.max(size());
        db.flush_hot_buffer("stream").unwrap();
    }
    assert!(written > 15 << 20, "{written} bytes are too few to test the limit");
    assert!(largest < 5 << 20, "the log reached {largest} bytes for one pending row");

    // Whatever was dropped from the log is in the files, and the rest is not lost.
    drop(db);
    let db = ChunkDb::open(path).unwrap();
    assert!(size() < 4096);
    let corrected = block_on(db.select_all("corrected").sum("v")).unwrap();
    assert_eq!(corrected as i64, 9 + 5);
    let stream = db.select_all("stream");
    assert_eq!(block_on(stream.count()).unwrap() as i64, 40 * ROWS);
    let total = block_on(db.select_all("stream").sum("v")).unwrap();
    assert_eq!(total as i64, (0..40).sum::<i64>() * ROWS);
}
