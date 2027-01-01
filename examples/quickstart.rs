//! The quickstart of the README: save three measurements and read them back.
//!
//! cargo run --example quickstart

use arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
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
    // Open the archive in the directory `db`, or create it.
    let mut db = ChunkDb::open("db")?;
    db.create_table(
        TableBuilder::new("measurements", "db")
            .add_column("time", "Int64", false)
            .add_column("sensor", "Utf8", false)
            .add_column("value", "Float64", true)
            .add_range_dimension("time", 3_600_000) // one file for each hour
            .add_hash_dimension("sensor", 4) // and each of 4 groups of sensors,
            .chunk_rows(1_000_000) // of at most a million rows
            .build(),
    )?;

    // Save a small batch to the log on disk. Queries can read it immediately.
    let rows = [(0, "pump", 20.5), (0, "valve", 1.0), (1000, "pump", 21.0)];
    db.insert_buffered("measurements", &batch(&rows)?)?;

    // Read.
    let pump = || db.select_all("measurements").filter(Filter::eq("sensor", "pump"));
    let (values, average) = (block_on(pump().count())?, block_on(pump().avg("value"))?);
    println!("pump: {values} values, average {average}");

    // Write the rows to the Parquet files too, for other programs.
    db.compact("measurements")?;
    Ok(())
}
