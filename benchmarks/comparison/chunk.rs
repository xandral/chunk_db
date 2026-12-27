//! Private in-process adapter for the comparison runner. One DB per process.
//! The mutex protects the handle only. Reads and writes share ChunkDb's own locks.
use arrow::array::{Array, Int64Array, UInt64Array};
use chunk_db::partitioning::i64_to_ordered_u64;
use chunk_db::{ChunkDb, DirectExecutor, Filter, RecordBatch, TableBuilder};
use futures::executor::block_on;
use std::cell::RefCell;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TABLE: &str = "samples";
const NAMES: [&str; 4] = ["id", "sensor", "tick", "v"];
static DB: Mutex<Option<Arc<ChunkDb>>> = Mutex::new(None);
thread_local! {
    static PIN: RefCell<Option<DirectExecutor>> = const { RefCell::new(None) };
}

fn db() -> Arc<ChunkDb> {
    DB.lock().unwrap().as_ref().unwrap().clone()
}

// This fixture aborts the run on the first failure. Never unwind through ctypes.
fn checked(op: impl FnOnce() -> i64) -> i64 {
    catch_unwind(AssertUnwindSafe(op)).unwrap_or(i64::MIN)
}

#[no_mangle]
pub extern "C" fn bench_control(command: i32) -> i64 {
    checked(|| {
        match command {
            0 => {
                let handle = DB.lock().unwrap().take().unwrap();
                assert_eq!(Arc::strong_count(&handle), 1);
            }
            1..=3 => {
                let path = std::env::var("CHUNK_BENCH_PATH").unwrap();
                let mut handle = ChunkDb::open(&path).unwrap();
                if command != 1 {
                    let mut builder = TableBuilder::new(TABLE, &path)
                        .add_primary_key("id", "Int64")
                        .add_column("sensor", "Int64", false)
                        .add_column("tick", "Int64", false)
                        .add_column("v", "Int64", false)
                        .chunk_rows(4096 * 32)
                        .add_range_dimension("tick", 4096)
                        .add_range_dimension("sensor", 8);
                    if command == 3 {
                        builder = builder.max_cell_rows(8192);
                    }
                    handle.create_table(builder.build()).unwrap();
                }
                assert!(DB.lock().unwrap().replace(Arc::new(handle)).is_none());
            }
            4 => {
                db().compact(TABLE).unwrap();
                db().collect_garbage(TABLE, Duration::ZERO).unwrap();
            }
            5 => PIN.with(|p| {
                assert!(p
                    .replace(Some(db().create_executor(TABLE).unwrap()))
                    .is_none())
            }),
            6 => PIN.with(|p| assert!(p.take().is_some())),
            7 => return db().adaptive_grid_stats(TABLE).unwrap().physical_chunks as i64,
            8 => {
                db().collect_garbage(TABLE, Duration::ZERO).unwrap();
            }
            _ => panic!("unknown command"),
        }
        0
    })
}

type Row = [i64; 4];

/// # Safety
/// Caller supplies count initialized, aligned rows of four i64s for this call.
#[no_mangle]
pub unsafe extern "C" fn bench_write(mode: i32, input: *const Row, count: usize) -> i64 {
    checked(|| {
        assert!(!input.is_null() && count > 0);
        let rows = unsafe { std::slice::from_raw_parts(input, count) };
        let db = db();
        if mode == 3 {
            let ids: Vec<_> = rows.iter().map(|r| i64_to_ordered_u64(r[0])).collect();
            db.delete_rows(TABLE, &ids).unwrap();
        } else {
            let mut columns = Vec::<(&str, Arc<dyn Array>)>::new();
            if mode == 1 {
                columns.push((
                    "__row_id",
                    Arc::new(UInt64Array::from_iter_values(
                        rows.iter().map(|r| i64_to_ordered_u64(r[0])),
                    )),
                ));
            }
            for (i, name) in NAMES.into_iter().enumerate() {
                columns.push((
                    name,
                    Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r[i]))),
                ));
            }
            let batch = RecordBatch::try_from_iter(columns).unwrap();
            match mode {
                0 => db.insert(TABLE, &batch),
                1 => db.update_rows(TABLE, &batch),
                2 => db.insert_buffered(TABLE, &batch),
                _ => panic!("unknown write"),
            }
            .unwrap();
        }
        count as i64
    })
}

#[repr(C)]
pub struct Answer {
    result: i64,
    capture_ns: i64,
}

/// # Safety
/// For a projected read, output must point to capacity writable, aligned
/// rows of four i64s. No buffer is retained after the call.
#[no_mangle]
pub unsafe extern "C" fn bench_read(
    id: i64,
    sensor: i64,
    lo: i64,
    hi: i64,
    output: *mut Row,
    capacity: usize,
) -> Answer {
    let mut capture_ns = 0;
    let result = checked(|| {
        let mut filters = Vec::new();
        if id >= 0 {
            filters.push(Filter::eq("id", id));
        }
        if sensor >= 0 {
            filters.push(Filter::eq("sensor", sensor));
        }
        if lo >= 0 {
            filters.extend(Filter::between("tick", lo, hi - 1));
        }
        PIN.with(|pin| {
            let saved = pin.borrow();
            let fresh;
            let view = if let Some(view) = saved.as_ref() {
                view
            } else {
                let start = Instant::now();
                fresh = db().create_executor(TABLE).unwrap();
                capture_ns = start.elapsed().as_nanos() as i64;
                &fresh
            };
            if output.is_null() {
                if id < 0 {
                    return block_on(view.sum(&filters, "v")).unwrap();
                }
                let batches = block_on(view.execute(&filters, None, Some(&["v".into()]))).unwrap();
                assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
                let b = batches.iter().find(|b| b.num_rows() == 1).unwrap();
                return ints(b, "v").value(0);
            }
            let fields = NAMES.map(str::to_owned);
            let batches = block_on(view.execute(&filters, None, Some(&fields))).unwrap();
            let dest = unsafe { std::slice::from_raw_parts_mut(output, capacity) };
            let mut n = 0;
            for batch in batches {
                let cols = NAMES.map(|name| ints(&batch, name));
                for i in 0..batch.num_rows() {
                    dest[n] = cols.map(|col| col.value(i));
                    n += 1;
                }
            }
            n as i64
        })
    });
    Answer { result, capture_ns }
}

fn ints<'a>(batch: &'a RecordBatch, name: &str) -> &'a Int64Array {
    let column = batch.column_by_name(name).unwrap();
    assert_eq!(column.null_count(), 0);
    column.as_any().downcast_ref().unwrap()
}
