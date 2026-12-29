//! The practical examples of the README in one program, which checks them.
//!
//! cargo run --example sensor_archive

use arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
use arrow::compute::kernels::numeric::sub;
use chunk_db::write::StreamConfig;
use chunk_db::{ChunkDb, Filter, RecordBatch, TableBuilder};
use futures::executor::block_on;
use std::sync::Arc;

/// Rows of time (in milliseconds), sensor and value, as an Arrow table.
fn batch(rows: &[(i64, &str, f64)]) -> chunk_db::Result<RecordBatch> {
    let columns: [(&str, ArrayRef); 3] = [
        ("time", Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0)))),
        ("sensor", Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1)))),
        ("value", Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.2)))),
    ];
    Ok(RecordBatch::try_from_iter(columns)?)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().unwrap();
    let mut db = ChunkDb::open(path)?;
    db.create_table(
        TableBuilder::new("measurements", path)
            .add_column("time", "Int64", false)
            .add_column("sensor", "Utf8", false)
            .add_column("value", "Float64", true)
            .add_range_dimension("time", 3_600_000)
            .add_hash_dimension("sensor", 4)
            .chunk_rows(1_000_000)
            .build(),
    )?;

    // Every write is saved at once. The rows also go to the Parquet files,
    // every 10,000 and at the end.
    let config = StreamConfig { buffer_capacity: 10_000 };
    let mut recorder = db.stream_inserter("measurements", config)?;
    for second in 0..600 {
        let time = second * 1000;
        recorder.write(&batch(&[(time, "pump", 22.5), (time, "valve", 1.0)])?)?;
    }
    recorder.close()?;

    // The pump stopped after eight minutes. Read the five minutes before.
    let stop = 480_000;
    let before = || {
        db.select(&["time", "value"])
            .from("measurements")
            .filter(Filter::eq("sensor", "pump"))
            .filter(Filter::between("time", stop - 300_000, stop))
    };
    let rows = block_on(before().execute())?; // a list of Arrow tables
    let highest = block_on(before().max_f64("value"))?;

    let found: usize = rows.iter().map(RecordBatch::num_rows).sum();
    println!("before the stop: {found} values, highest {highest:?}");
    assert_eq!((found, highest), (301, Some(22.5)));

    // Since the second minute the pump sensor reads 2 degrees too high.
    let wrong = db
        .select(&["__row_id", "time", "sensor", "value"])
        .from("measurements")
        .filter(Filter::eq("sensor", "pump"))
        .filter(Filter::gte("time", 120_000));
    for rows in block_on(wrong.execute())? {
        // Give the rows back whole: `__row_id` tells which ones to replace.
        let mut columns = rows.columns().to_vec();
        columns[3] = sub(&columns[3], &Float64Array::new_scalar(2.0))?;
        db.update_rows("measurements", &RecordBatch::try_new(rows.schema(), columns)?)?;
    }
    db.compact("measurements")?; // other programs now see the new values

    let pump = |value| {
        let pump = db.select_all("measurements").filter(Filter::eq("sensor", "pump"));
        block_on(pump.filter(Filter::eq("value", value)).count())
    };
    let (as_read, corrected) = (pump(22.5)?, pump(20.5)?);
    println!("pump: {as_read} values as they were read, {corrected} corrected");
    assert_eq!((as_read, corrected), (120, 480));
    Ok(())
}
