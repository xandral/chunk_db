//! Latency on a larger archive: copies of the 24-cycle trace, one after the
//! other in time. `benchmarks/comparison/scale.py` runs the same operations on
//! DuckDB, and benchmarks/README.md explains how to prepare the input. Both
//! compare every answer with the trace, outside the measured time.
//!
//! cargo run --release --example archive_scale -- 24-base.csv WORK_DIR COPIES

use std::cell::RefCell;
use std::collections::HashSet;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{ArrayRef, AsArray, Int64Array, UInt64Array};
use arrow::datatypes::Int64Type;
use chunk_db::partitioning::i64_to_ordered_u64;
use chunk_db::{ChunkDb, Filter, RecordBatch, TableBuilder};
use futures::executor::block_on;

const TABLE: &str = "samples";
const COLUMNS: [&str; 4] = ["id", "sensor", "tick", "v"];
/// Hundredths of a second in one copy and in one time partition, respectively.
const SPAN: i64 = 144_000;
const FILE_TICKS: u64 = 65_536;
const CORRECTIONS: i64 = 40;
const APPENDS: i64 = 60;
const BATCH_ROWS: usize = 73;

/// The rows of the trace, moved to the given copy.
fn batch(rows: &[[i64; 4]], copy: i64, with_row_id: bool) -> RecordBatch {
    let shift = [copy * SPAN * 32, 0, copy * SPAN, 0];
    let column = |j: usize| rows.iter().map(move |row| row[j] + shift[j]);
    let mut columns: Vec<(&str, ArrayRef)> = vec![];
    if with_row_id {
        let ids = UInt64Array::from_iter_values(column(0).map(i64_to_ordered_u64));
        columns.push(("__row_id", Arc::new(ids)));
    }
    for (j, name) in COLUMNS.into_iter().enumerate() {
        columns.push((name, Arc::new(Int64Array::from_iter_values(column(j)))));
    }
    RecordBatch::try_from_iter(columns).unwrap()
}

/// What a window must return: the rows of the trace from tick `start`, moved to
/// their copy and corrected. The trace is in order of time, then of sensor.
fn expected(
    rows: &[[i64; 4]],
    corrected: &HashSet<i64>,
    start: i64,
    ticks: i64,
    sensor: Option<i64>,
) -> Vec<[i64; 4]> {
    let mut found = vec![];
    for copy in start / SPAN..=(start + ticks - 1) / SPAN {
        let from = start - copy * SPAN;
        let first = rows.partition_point(|row| row[2] < from);
        let last = rows.partition_point(|row| row[2] < from + ticks);
        for &[id, of, tick, v] in &rows[first..last] {
            if sensor.is_none_or(|sensor| sensor == of) {
                let id = id + copy * SPAN * 32;
                let v = v + i64::from(corrected.contains(&id));
                found.push([id, of, tick + copy * SPAN, v]);
            }
        }
    }
    found
}

/// The rows of an answer, in order of ID.
fn sorted(batches: &[RecordBatch]) -> Vec<[i64; 4]> {
    let mut found = vec![];
    for batch in batches {
        let columns = COLUMNS.map(|name| batch[name].as_primitive::<Int64Type>());
        found.extend((0..batch.num_rows()).map(|i| columns.map(|column| column.value(i))));
    }
    found.sort_unstable();
    found
}

/// The timed windows can miss a corrected row and always stop before the new rows.
/// Check each affected tick against the trace, then the entire appended suffix.
fn verify_writes(db: &ChunkDb, rows: &[[i64; 4]], copies: i64, corrected: &HashSet<i64>) {
    assert_eq!(corrected.len(), CORRECTIONS as usize);
    for &id in corrected {
        let tick = id / 32;
        let query = db
            .select(&COLUMNS)
            .from(TABLE)
            .filter(Filter::eq("tick", tick));
        let found = block_on(query.execute()).unwrap();
        let want = expected(rows, corrected, tick, 1, None);
        assert!(want.iter().any(|row| row[0] == id), "unknown ID {id}");
        assert_eq!(sorted(&found), want, "wrong correction at ID {id}");
    }

    let total = SPAN * copies;
    let added = APPENDS as usize * BATCH_ROWS;
    let query = db
        .select(&COLUMNS)
        .from(TABLE)
        .filter(Filter::gte("tick", total));
    let found = sorted(&block_on(query.execute()).unwrap());
    assert_eq!(found.len(), added, "wrong number of appended rows");
    for (row, &[id, sensor, tick, v]) in found.iter().zip(&rows[..added]) {
        assert_eq!(*row, [id + total * 32, sensor, tick + total, v]);
    }
    let count = block_on(db.select_all(TABLE).count()).unwrap();
    assert_eq!(count, rows.len() as i64 * copies + added as i64);
    println!("  verified {CORRECTIONS} corrections, {added} appended rows, {count} rows in total");
}

/// The size of a file, or of everything in a directory.
fn bytes(path: &Path) -> u64 {
    if path.is_dir() {
        let entries = std::fs::read_dir(path).unwrap();
        entries.map(|entry| bytes(&entry.unwrap().path())).sum()
    } else {
        path.metadata().unwrap().len()
    }
}

/// Repeat an operation that returns the time it took.
fn measure(name: &str, times: i64, operation: impl FnMut(i64) -> Duration) {
    let mut times: Vec<_> = (0..times).map(operation).collect();
    times.sort_unstable();
    let ms = |percent: usize| times[(times.len() - 1) * percent / 100].as_secs_f64() * 1e3;
    println!("  {name:32} p50 {:8.2} ms  p95 {:8.2} ms", ms(50), ms(95));
}

fn timed<T>(operation: impl FnOnce() -> T) -> (Duration, T) {
    let start = Instant::now();
    let result = operation();
    (start.elapsed(), result)
}

fn main() {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let [input, path, copies] = &arguments[..] else {
        panic!("usage: archive_scale 24-base.csv WORK_DIR COPIES");
    };
    let copies: i64 = copies.parse().unwrap();
    assert!(
        copies >= 3,
        "one hour does not fit in fewer than three copies"
    );
    assert!(!Path::new(path).exists(), "{path} already exists");
    let rows: Vec<[i64; 4]> = BufReader::new(File::open(input).unwrap())
        .lines()
        .map(|line| {
            let line = line.unwrap();
            let mut fields = line.split(',').map(|field| field.parse().unwrap());
            std::array::from_fn(|_| fields.next().unwrap())
        })
        .collect();

    let table = TableBuilder::new(TABLE, path)
        .add_primary_key("id", "Int64")
        .add_column("sensor", "Int64", false)
        .add_column("tick", "Int64", false)
        .add_column("v", "Int64", false)
        .chunk_rows(FILE_TICKS * 32)
        .add_range_dimension("tick", FILE_TICKS)
        .add_range_dimension("sensor", 8);
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(table.build()).unwrap();
    let (load, ()) = timed(|| {
        for copy in 0..copies {
            db.insert(TABLE, &batch(&rows, copy, false)).unwrap();
        }
    });
    db.collect_garbage(TABLE, Duration::ZERO).unwrap();
    let files = db.live_chunk_files(TABLE).unwrap().len();
    drop(db);
    let mib = |bytes: u64| bytes as f64 / f64::from(1 << 20);
    let chunks = Path::new(path).join(TABLE).join("chunks");
    let (everything, parquet) = (mib(bytes(Path::new(path))), mib(bytes(&chunks)));
    let (open, db) = timed(|| ChunkDb::open(path).unwrap());
    println!(
        "ChunkDB: {} rows, load {:.1} s, {everything:.1} MiB, \
         of which {parquet:.1} in {files} Parquet files, open {:.0} ms",
        rows.len() as i64 * copies,
        load.as_secs_f64(),
        open.as_secs_f64() * 1e3
    );

    // Windows spread over the whole archive.
    let total = SPAN * copies;
    let corrected = RefCell::new(HashSet::new());
    let window = |i: i64, ticks: i64, sensor: Option<i64>| {
        let start = i * 7_919_993 % (total - ticks);
        let mut filters = Filter::between("tick", start, start + ticks - 1).to_vec();
        filters.extend(sensor.map(|sensor| Filter::eq("sensor", sensor)));
        let (time, found) = timed(|| {
            let mut query = db.select(&COLUMNS).from(TABLE);
            for filter in filters {
                query = query.filter(filter);
            }
            block_on(query.execute()).unwrap()
        });
        let expected = expected(&rows, &corrected.borrow(), start, ticks, sensor);
        assert!(sorted(&found) == expected, "wrong rows from tick {start}");
        time
    };
    measure("10 s, all sensors", 200, |i| window(i, 1_000, None));
    measure("1 h, one sensor", 20, |i| window(i, 360_000, Some(3)));
    let sum = rows.iter().map(|row| row[3]).sum::<i64>() * copies;
    measure("sum of everything", 5, |_| {
        let (time, found) = timed(|| block_on(db.select_all(TABLE).sum("v")).unwrap());
        assert_eq!(found, sum);
        time
    });
    measure("correct 1 stored row", CORRECTIONS, |i| {
        let mut row = rows[(i as usize * 26_007) % rows.len()];
        let copy = i * 7 % copies;
        corrected.borrow_mut().insert(row[0] + copy * SPAN * 32);
        row[3] += 1;
        let row = batch(&[row], copy, true);
        timed(|| db.update_rows(TABLE, &row).unwrap()).0
    });
    measure("append 73 rows", APPENDS, |i| {
        let start = i as usize * BATCH_ROWS;
        let new = batch(&rows[start..start + BATCH_ROWS], copies, false);
        timed(|| db.insert_buffered(TABLE, &new).unwrap()).0
    });
    measure("10 s, with pending corrections", 60, |i| {
        window(i, 1_000, None)
    });
    verify_writes(&db, &rows, copies, &corrected.borrow());
}
