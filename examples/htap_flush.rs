//! Diagnose the cost of a correction that follows buffered samples.
//! Input is the directory produced by benchmarks/comparison/run.py prepare.
use arrow::array::{Array, ArrayRef, Int64Array, UInt64Array};
use chunk_db::partitioning::i64_to_ordered_u64;
use chunk_db::{ChunkDb, RecordBatch, TableBuilder};
use futures::executor::block_on;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

type Row = [i64; 4];
const FIELDS: [&str; 4] = ["id", "sensor", "tick", "v"];
const TABLE: &str = "samples";
const N: usize = 30 * 728;

fn load(path: PathBuf, count: usize) -> Vec<Row> {
    let rows: Vec<_> = BufReader::new(std::fs::File::open(path).unwrap())
        .lines()
        .take(count)
        .map(|line| {
            let line = line.unwrap();
            let mut fields = line.split(',');
            let row = std::array::from_fn(|_| fields.next().unwrap().parse().unwrap());
            assert!(fields.next().is_none());
            row
        })
        .collect();
    assert_eq!(rows.len(), count);
    rows
}

fn batch(rows: &[Row], update: bool) -> RecordBatch {
    let mut fields: Vec<(&str, ArrayRef)> = vec![];
    if update {
        fields.push((
            "__row_id",
            Arc::new(UInt64Array::from_iter_values(
                rows.iter().map(|r| i64_to_ordered_u64(r[0])),
            )),
        ));
    }
    for (j, field) in FIELDS.iter().enumerate() {
        fields.push((
            field,
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r[j]))),
        ));
    }
    RecordBatch::try_from_iter(fields).unwrap()
}

fn verify(path: &str, expected: &[Row]) {
    let db = ChunkDb::open(path).unwrap();
    let result = block_on(db.select(&FIELDS).from(TABLE).execute()).unwrap();
    let mut rows = Vec::with_capacity(expected.len());
    for block in result {
        let cols = FIELDS.map(|name| {
            let c = block.column_by_name(name).unwrap();
            assert_eq!(c.null_count(), 0);
            c.as_any().downcast_ref::<Int64Array>().unwrap()
        });
        for i in 0..block.num_rows() {
            rows.push(cols.map(|c| c.value(i)));
        }
    }
    rows.sort_unstable();
    assert!(rows == expected, "different rows after reopen");
}

fn main() {
    let input = PathBuf::from(std::env::args_os().nth(1).expect("input directory"));
    let mut expected = load(input.join("24-base.csv"), 24 * 43680);
    let initial = batch(&expected, false);
    let mut groups = vec![vec![]; 300];
    for row in load(input.join("24-stream.csv"), N) {
        groups[((row[2] - 144000) / 10) as usize].push(row);
    }
    // Same 400 ms delays and batches as live.py. Replay without sleeps.
    for i in (0..300).step_by(10) {
        let delayed = groups[i].pop().unwrap();
        groups[i + 4].push(delayed);
    }
    let inserts: Vec<_> = groups.iter().map(|g| batch(g, false)).collect();
    let mut edits = Vec::new();
    for (i, rows) in groups.iter_mut().enumerate() {
        if i % 5 == 2 {
            for r in &mut rows[..8] {
                r[3] += 1;
            }
            edits.push(batch(&rows[..8], true));
        }
    }
    expected.extend(groups.into_iter().flatten());
    expected.sort_unstable();

    println!("layout,pass,edit,explicit_flush,flush_ns,update_ns,total_ns");
    for (pass, adaptive) in [(0, false), (0, true), (1, true), (1, false)] {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().to_str().unwrap();
        let mut db = ChunkDb::open(path).unwrap();
        let mut builder = TableBuilder::new(TABLE, path)
            .add_primary_key("id", "Int64")
            .add_column("sensor", "Int64", false)
            .add_column("tick", "Int64", false)
            .add_column("v", "Int64", false)
            .chunk_rows(4096 * 32)
            .add_range_dimension("tick", 4096)
            .add_range_dimension("sensor", 8);
        if adaptive {
            builder = builder.max_cell_rows(8192);
        }
        db.create_table(builder.build()).unwrap();
        db.insert(TABLE, &initial).unwrap();
        db.collect_garbage(TABLE, Duration::ZERO).unwrap();
        drop(db);
        let db = ChunkDb::open(path).unwrap();
        let mut log = Vec::new();
        for (i, rows) in inserts.iter().enumerate() {
            db.insert_buffered(TABLE, rows).unwrap();
            if i % 5 != 2 {
                continue;
            }
            let edit = i / 5;
            // Each position takes both paths on the same logical input.
            let explicit = (edit + pass) % 2 == 0;
            let start = Instant::now();
            let flush = if explicit {
                assert!(db.flush_hot_buffer(TABLE).unwrap().is_some());
                start.elapsed().as_nanos()
            } else {
                0
            };
            db.update_rows(TABLE, &edits[edit]).unwrap();
            let total = start.elapsed().as_nanos();
            log.push((edit, explicit, flush, total - flush, total));
        }
        drop(db);
        verify(path, &expected);
        let layout = if adaptive { "adaptive" } else { "fixed" };
        for (edit, explicit, flush, update, total) in log {
            println!("{layout},{pass},{edit},{explicit},{flush},{update},{total}");
        }
    }
}
