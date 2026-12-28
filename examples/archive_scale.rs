//! Latency on a larger archive: copies of the 24-cycle trace, one after the
//! other in time. `benchmarks/comparison/scale.py` runs the same operations on
//! DuckDB, and benchmarks/README.md explains how to prepare the input.
//!
//! cargo run --release --example archive_scale -- 24-base.csv WORK_DIR COPIES

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{ArrayRef, Int64Array, UInt64Array};
use chunk_db::partitioning::i64_to_ordered_u64;
use chunk_db::{ChunkDb, Filter, RecordBatch, TableBuilder};
use futures::executor::block_on;

const TABLE: &str = "samples";
const COLUMNS: [&str; 4] = ["id", "sensor", "tick", "v"];
/// Hundredths of a second in one copy, and in one file.
const SPAN: i64 = 144_000;
const FILE_TICKS: u64 = 65_536;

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
    assert!(
        !std::path::Path::new(path).exists(),
        "{path} already exists"
    );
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
    let files = db.live_chunk_files(TABLE).unwrap();
    let chunks = std::path::Path::new(path).join(TABLE).join("chunks");
    let bytes: u64 = files
        .iter()
        .map(|file| chunks.join(file).metadata().unwrap().len())
        .sum();
    drop(db);
    let (open, db) = timed(|| ChunkDb::open(path).unwrap());
    println!(
        "ChunkDB: {} rows, load {:.1} s, {:.1} MiB in {} files, open {:.0} ms",
        rows.len() as i64 * copies,
        load.as_secs_f64(),
        bytes as f64 / f64::from(1 << 20),
        files.len(),
        open.as_secs_f64() * 1e3
    );

    // Windows spread over the whole archive.
    let total = SPAN * copies;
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
        // The slowest sensors have one sample per 100 ticks, the others more.
        let found: usize = found.iter().map(RecordBatch::num_rows).sum();
        assert!(found as i64 >= ticks / 100, "{found} rows in {ticks} ticks");
        time
    };
    measure("10 s, all sensors", 200, |i| window(i, 1_000, None));
    measure("1 h, one sensor", 20, |i| window(i, 360_000, Some(3)));
    measure("sum of everything", 5, |_| {
        timed(|| block_on(db.select_all(TABLE).sum("v")).unwrap()).0
    });
    measure("correct 1 stored row", 40, |i| {
        let mut row = rows[(i as usize * 26_007) % rows.len()];
        row[3] += 1;
        let row = batch(&[row], i * 7 % copies, true);
        timed(|| db.update_rows(TABLE, &row).unwrap()).0
    });
    measure("append 73 rows", 60, |i| {
        let start = i as usize * 73;
        let new = batch(&rows[start..start + 73], copies, false);
        timed(|| db.insert_buffered(TABLE, &new).unwrap()).0
    });
    measure("10 s, with pending corrections", 60, |i| {
        window(i, 1_000, None)
    });
}
