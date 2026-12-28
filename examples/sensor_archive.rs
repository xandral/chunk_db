//! A small archive of sensor measurements, as shown in the README.
//!
//! cargo run --example sensor_archive

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
use chunk_db::{ChunkDb, Filter, RecordBatch, TableBuilder};
use futures::executor::block_on;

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
            .add_range_dimension("time", 3_600_000) // one hour per file
            .add_hash_dimension("sensor", 4) // four groups of sensors
            .chunk_rows(1_000_000)
            .with_snowflake_id() // sensors can measure at the same instant
            .build(),
    )?;

    // On disk and visible to queries when the call returns.
    db.insert_buffered(
        "measurements",
        &batch(&[(0, "pump", 20.5), (0, "valve", 1.0), (1000, "pump", 99.9)])?,
    )?;

    // Read a measurement with its identifier, correct it and write it back.
    let wrong = db
        .select(&["__row_id", "time", "sensor", "value"])
        .from("measurements")
        .filter(Filter::eq("sensor", "pump"))
        .filter(Filter::gt("value", 90.0));
    for found in block_on(wrong.execute())? {
        let mut columns = found.columns().to_vec();
        let value = found.schema().index_of("value")?;
        columns[value] = Arc::new(Float64Array::from(vec![21.0; found.num_rows()]));
        db.update_rows(
            "measurements",
            &RecordBatch::try_new(found.schema(), columns)?,
        )?;
    }

    let pump = || {
        db.select_all("measurements")
            .filter(Filter::eq("sensor", "pump"))
    };
    println!(
        "{} values, maximum {:?}",
        block_on(pump().count())?,
        block_on(pump().max_f64("value"))?
    );

    // Write what is buffered or corrected into the Parquet files, then remove
    // the files replaced more than an hour ago.
    db.compact("measurements")?;
    db.collect_garbage("measurements", Duration::from_secs(3600))?;

    // The files that other programs can read now.
    let manifest = dir.path().join("measurements/manifest.json");
    println!("{}", std::fs::read_to_string(manifest)?);
    Ok(())
}
