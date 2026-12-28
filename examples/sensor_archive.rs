//! The examples of the README in one program, which checks their results.
//!
//! cargo run --example sensor_archive

use arrow::array::{ArrayRef, AsArray, Float64Array, Int64Array, StringArray};
use arrow::datatypes::UInt64Type;
use chunk_db::write::{AutoCompactionConfig, StreamConfig};
use chunk_db::{ChunkDb, Filter, RecordBatch, TableBuilder};
use futures::executor::block_on;
use std::sync::Arc;
use std::time::Duration;

/// Rows of (time in milliseconds, sensor, value).
fn batch(rows: &[(i64, &str, f64)]) -> chunk_db::Result<RecordBatch> {
    let time = Int64Array::from_iter_values(rows.iter().map(|row| row.0));
    let sensor = StringArray::from_iter_values(rows.iter().map(|row| row.1));
    let value = Float64Array::from_iter_values(rows.iter().map(|row| row.2));
    Ok(RecordBatch::try_from_iter([
        ("time", Arc::new(time) as ArrayRef),
        ("sensor", Arc::new(sensor) as ArrayRef),
        ("value", Arc::new(value) as ArrayRef),
    ])?)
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

    // Every write is synced to the disk. The rows move to the Parquet files
    // every 10,000 and at the end.
    let config = StreamConfig { buffer_capacity: 10_000 };
    let mut recorder = db.stream_inserter("measurements", config)?;
    for second in 0..60 {
        let time = second * 1000;
        recorder.write(&batch(&[(time, "pump", 20.5), (time, "valve", 1.0)])?)?;
    }
    recorder.close()?;

    // One impossible reading, and one of a sensor that was being tested.
    db.insert_buffered("measurements", &batch(&[(60_000, "pump", 999.0)])?)?;
    db.insert_buffered("measurements", &batch(&[(60_000, "test", 0.0)])?)?;

    // Read the wrong rows with their identifier, `__row_id`.
    let wrong = db
        .select(&["__row_id", "time", "sensor", "value"])
        .from("measurements")
        .filter(Filter::eq("sensor", "pump"))
        .filter(Filter::gt("value", 100.0));
    for rows in block_on(wrong.execute())? {
        // Write them back whole, with the new value.
        let mut columns = rows.columns().to_vec();
        columns[3] = Arc::new(Float64Array::from(vec![20.5; rows.num_rows()]));
        db.update_rows("measurements", &RecordBatch::try_new(rows.schema(), columns)?)?;
    }

    // Deleting takes the identifiers alone.
    let test = db.select(&["__row_id"]).from("measurements").filter(Filter::eq("sensor", "test"));
    for rows in block_on(test.execute())? {
        db.delete_rows("measurements", rows["__row_id"].as_primitive::<UInt64Type>().values())?;
    }

    // Two sensors in one hour, and only the columns that are needed.
    let hour = db
        .select(&["time", "value"])
        .from("measurements")
        .filter(Filter::between("time", 0, 3_600_000))
        .filter(Filter::eq("sensor", "pump").or(Filter::eq("sensor", "valve")));
    let mut found = 0;
    for rows in block_on(hour.execute())? {
        found += rows.num_rows();
    }

    // Totals of a floating-point column. For integers: `sum`, `min` and `max`.
    let pump = || db.select_all("measurements").filter(Filter::eq("sensor", "pump"));
    let average = block_on(pump().avg("value"))?;
    let highest = block_on(pump().max_f64("value"))?;

    println!("{found} rows, pump: average {average}, highest {highest:?}");
    assert_eq!((found, average, highest), (121, 20.5, Some(20.5)));

    // Write what is buffered or corrected into the Parquet files, then remove
    // the files that were replaced more than an hour ago.
    db.compact("measurements")?;
    db.collect_garbage("measurements", Duration::from_secs(3600))?;

    // Or compact in the background, whenever enough changes are waiting.
    let compaction = db.start_auto_compaction("measurements", AutoCompactionConfig::default());
    assert_eq!(compaction.last_error(), None);

    // The files that other programs can read now.
    println!("{}", std::fs::read_to_string(dir.path().join("measurements/manifest.json"))?);
    assert_eq!(block_on(db.select_all("measurements").count())?, 121);
    Ok(())
}
