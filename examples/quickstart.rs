//! The quickstart of the README: record a few measurements and read them back.
//!
//! cargo run --example quickstart

use arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
use chunk_db::{ChunkDb, Filter, RecordBatch, TableBuilder};
use futures::executor::block_on;
use std::sync::Arc;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Creates the directory `db` the first time, then opens it.
    let mut db = ChunkDb::open("db")?;
    db.create_table(
        TableBuilder::new("measurements", "db")
            .add_column("time", "Int64", false) // milliseconds
            .add_column("sensor", "Utf8", false)
            .add_column("value", "Float64", true)
            .add_range_dimension("time", 3_600_000) // each file covers one hour
            .add_hash_dimension("sensor", 4) // and one of four groups of sensors,
            .chunk_rows(1_000_000) // with at most a million rows
            .build(),
    )?;

    // Three measurements, as Arrow columns. When the call returns they are on
    // disk and every query sees them.
    let batch = RecordBatch::try_from_iter([
        ("time", Arc::new(Int64Array::from(vec![0, 0, 1000])) as ArrayRef),
        ("sensor", Arc::new(StringArray::from(vec!["pump", "valve", "pump"])) as ArrayRef),
        ("value", Arc::new(Float64Array::from(vec![20.5, 1.0, 21.0])) as ArrayRef),
    ])?;
    db.insert_buffered("measurements", &batch)?;

    let pump = || db.select_all("measurements").filter(Filter::eq("sensor", "pump"));
    println!("{} values", block_on(pump().count())?);
    println!("maximum {:?}", block_on(pump().max_f64("value"))?);

    // Write the buffered rows to the Parquet files.
    db.flush_hot_buffer("measurements")?;
    Ok(())
}
