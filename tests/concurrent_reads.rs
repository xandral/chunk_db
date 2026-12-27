//! Readers run without pause next to a writer that flushes, compacts, splits
//! and collects garbage. Every view must be one committed state, at least as
//! recent as the last write that returned, and must not change while held.
use arrow::array::{ArrayRef, AsArray, Int64Array, UInt64Array};
use arrow::datatypes::Int64Type;
use chunk_db::{ChunkDb, DirectExecutor, RecordBatch, TableBuilder};
use futures::executor::block_on;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

const T: &str = "ledger";
/// Row 0 holds the number of the last write. Pairs of rows (2k, 2k + 1) hold
/// opposite values and appear, change and disappear together.
const PAIRS: i64 = 24;

fn batch(rows: &[(i64, i64)]) -> RecordBatch {
    let keys = rows.iter().map(|row| row.0 as u64 ^ (1 << 63));
    RecordBatch::try_from_iter([
        ("__row_id", Arc::new(UInt64Array::from_iter_values(keys)) as ArrayRef),
        ("id", Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef),
        ("v", Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))) as ArrayRef),
    ])
    .unwrap()
}

fn read(view: &DirectExecutor) -> BTreeMap<i64, i64> {
    let mut rows = BTreeMap::new();
    for batch in block_on(view.execute(&[], None, None)).unwrap() {
        let column = |name| batch[name].as_primitive::<Int64Type>().values().to_vec();
        for (id, value) in column("id").into_iter().zip(column("v")) {
            assert_eq!(rows.insert(id, value), None, "row {id} appears twice");
        }
    }
    rows
}

fn check(rows: &BTreeMap<i64, i64>) {
    for (id, value) in rows.range(2..) {
        assert_eq!(rows.get(&(id ^ 1)), Some(&-value), "half of a write is visible");
    }
}

fn stress(max_cell_rows: Option<u64>, seed: u64) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path).unwrap();
    let mut table = TableBuilder::new(T, path)
        .add_column("id", "Int64", false)
        .add_column("v", "Int64", false)
        .chunk_rows(8)
        .with_primary_key_as_row_id("id")
        .add_column_group(vec!["id"])
        .add_column_group(vec!["v"]);
    if let Some(rows) = max_cell_rows {
        table = table.chunk_rows(1 << 20).max_cell_rows(rows);
    }
    db.create_table(table.build()).unwrap();
    db.insert(T, &batch(&[(0, 0)])).unwrap();
    let returned = AtomicI64::new(0);
    let writing = AtomicBool::new(true);
    let views = AtomicI64::new(0);

    std::thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                let mut newest = 0;
                while writing.load(SeqCst) {
                    let floor = returned.load(SeqCst).max(newest);
                    let view = db.create_executor(T).unwrap();
                    let rows = read(&view);
                    check(&rows);
                    newest = rows[&0];
                    assert!(newest >= floor, "write {newest} after {floor}");
                    std::thread::sleep(Duration::from_millis(newest as u64 % 5));
                    assert_eq!(read(&view), rows, "the view changed");
                    views.fetch_add(1, SeqCst);
                }
            });
        }
        // Stop the readers also when the writer fails.
        struct Stop<'a>(&'a AtomicBool);
        impl Drop for Stop<'_> {
            fn drop(&mut self) {
                self.0.store(false, SeqCst);
            }
        }
        let _stop = Stop(&writing);
        let mut model = BTreeMap::from([(0, 0)]);
        let mut state = seed;
        let mut next = |n: i64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as i64 % n
        };
        for step in 1..=250 {
            let (id, action) = (2 * (1 + next(PAIRS)), next(10));
            let pair = [(id, step), (id + 1, -step)];
            // The step number changes in the same transaction as the pair, or
            // right after it when one call cannot do both.
            if !model.contains_key(&id) {
                match action {
                    0..=2 => db.insert(T, &batch(&pair)).unwrap(),
                    _ => db.insert_buffered(T, &batch(&pair)).unwrap(),
                };
                db.update_rows(T, &batch(&[(0, step)])).unwrap();
                model.extend(pair);
            } else if action < 7 {
                db.update_rows(T, &batch(&[(0, step), pair[0], pair[1]])).unwrap();
                model.extend(pair);
            } else {
                let keys = [id, id + 1].map(|id| id as u64 ^ (1 << 63));
                db.delete_rows(T, &keys).unwrap();
                db.update_rows(T, &batch(&[(0, step)])).unwrap();
                model.remove(&id);
                model.remove(&(id + 1));
            }
            model.insert(0, step);
            returned.store(step, SeqCst);
            match next(8) {
                0 => drop(db.flush_hot_buffer(T).unwrap()),
                1 => drop(db.compact(T).unwrap()),
                _ => {}
            }
            db.collect_garbage(T, Duration::ZERO).unwrap();
            assert_eq!(read(&db.create_executor(T).unwrap()), model, "step {step}");
        }
    });
    assert!(views.load(SeqCst) > 0);
    // Without readers, only the current files remain.
    db.collect_garbage(T, Duration::ZERO).unwrap();
    let files = std::fs::read_dir(dir.path().join(T).join("chunks")).unwrap().count();
    assert_eq!(files, db.live_chunk_files(T).unwrap().len());
}

#[test]
fn views_on_a_fixed_grid_are_whole_recent_and_stable() {
    stress(None, 1);
}

#[test]
fn views_on_an_adaptive_grid_are_whole_recent_and_stable() {
    stress(Some(6), 2);
}
