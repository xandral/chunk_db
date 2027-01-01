//! Write the quickstart table and measure its files after garbage collection.
//! readme_size.py supplies the trace and checks all the values in both databases.

use arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
use chunk_db::{ChunkDb, RecordBatch, TableBuilder};
use futures::executor::block_on;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const TABLE: &str = "measurements";
const TICKS: i64 = 144_000;

fn size(path: &Path) -> u64 {
    if path.is_file() {
        path.metadata().unwrap().len()
    } else {
        path.read_dir()
            .unwrap()
            .map(|e| size(&e.unwrap().path()))
            .sum()
    }
}

fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [input, path, copies, names] = &args[..] else {
        panic!("usage: readme_size 24-base.csv NEW_DIR COPIES SENSOR_NAMES");
    };
    let copies: usize = copies.parse().unwrap();
    let names: Vec<_> = names.split(',').collect();
    let root = Path::new(path);
    assert!(!root.exists() && copies > 0);
    let mut rows = Vec::new();
    for line in BufReader::new(File::open(input).unwrap()).lines() {
        let line = line.unwrap();
        let mut fields = line.split(',').map(|x| x.parse::<i64>().unwrap());
        let [id, sensor, tick, value] = std::array::from_fn(|_| fields.next().unwrap());
        assert_eq!(id, tick * 32 + sensor);
        rows.push((tick, names[sensor as usize], value as f64 / 1e6));
    }
    assert_eq!(rows.len(), 1_048_320);
    let mut db = ChunkDb::open(path).unwrap();
    db.create_table(
        TableBuilder::new(TABLE, path)
            .add_column("time", "Int64", false)
            .add_column("sensor", "Utf8", false)
            .add_column("value", "Float64", true)
            .add_range_dimension("time", 3_600_000)
            .add_hash_dimension("sensor", 4)
            .chunk_rows(1_000_000)
            .build(),
    )
    .unwrap();
    for i in 0..copies {
        let cols: [(&str, ArrayRef); 3] = [
            (
                "time",
                Arc::new(Int64Array::from_iter_values(
                    rows.iter().map(|r| (r.0 + TICKS * i as i64) * 10),
                )),
            ),
            (
                "sensor",
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
            ),
            (
                "value",
                Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.2))),
            ),
        ];
        db.insert(TABLE, &RecordBatch::try_from_iter(cols).unwrap())
            .unwrap();
    }
    db.collect_garbage(TABLE, Duration::ZERO).unwrap();
    let files = db.live_chunk_files(TABLE).unwrap();
    drop(db);
    let (all, pq) = (size(root), size(&root.join(TABLE).join("chunks")));
    let mut groups = 0;
    let mut bloom = 0u64;
    for file in &files {
        let r = ParquetRecordBatchReaderBuilder::try_new(
            File::open(root.join(TABLE).join("chunks").join(file)).unwrap(),
        )
        .unwrap();
        for group in r.metadata().row_groups() {
            groups += 1;
            for c in group.columns() {
                if c.bloom_filter_offset().is_some() {
                    assert_eq!(c.column_path().string(), "sensor");
                    bloom += c.bloom_filter_length().unwrap() as u64;
                }
            }
        }
    }
    let db = ChunkDb::open(path).unwrap();
    let count = block_on(db.select_all(TABLE).count()).unwrap();
    assert_eq!(count as usize, rows.len() * copies);
    println!(
        "ChunkDB rows={count} total={all} parquet={pq} bloom={bloom} groups={groups} files={}",
        files.len()
    );
}
