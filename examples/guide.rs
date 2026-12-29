//! The code of docs/guide.md in one program, which checks the results.
//!
//! cargo run --example guide

use arrow::array::{ArrayRef, AsArray, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{Float64Type, Int64Type, UInt64Type};
use chunk_db::write::AutoCompactionConfig;
use chunk_db::{ChunkDb, Filter, RecordBatch, TableBuilder};
use futures::executor::block_on;
use std::sync::Arc;
use std::time::Duration;

fn batch(rows: &[(i64, &str, f64)]) -> chunk_db::Result<RecordBatch> {
    let columns: [(&str, ArrayRef); 3] = [
        ("time", Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0)))),
        ("sensor", Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1)))),
        ("value", Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.2)))),
    ];
    Ok(RecordBatch::try_from_iter(columns)?)
}

async fn highest(db: Arc<ChunkDb>) -> Result<Option<f64>, Box<dyn std::error::Error>> {
    let query = move || block_on(db.select_all("measurements").max_f64("value"));
    Ok(tokio::task::spawn_blocking(query).await??)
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

    // One value for each sensor and instant: saving it again replaces it.
    db.create_table(
        TableBuilder::new("readings", path)
            .add_column("time", "Int64", false)
            .add_column("sensor", "Utf8", false)
            .add_column("value", "Float64", true)
            .with_composite_key_as_row_id(vec!["time", "sensor"])
            .chunk_rows(u64::MAX) // always, with this kind of key
            .add_range_dimension("time", 3_600_000)
            .add_hash_dimension("sensor", 4)
            .build(),
    )?;
    for value in [20.5, 21.0] {
        db.insert("readings", &batch(&[(0, "pump", value)])?)?;
    }
    assert_eq!(block_on(db.select_all("readings").count())?, 1);
    assert_eq!(block_on(db.select_all("readings").max_f64("value"))?, Some(21.0));

    let rows = [(0, "pump", 20.5), (0, "valve", 1.0), (1000, "pump", 21.0), (1000, "test", 9.9)];
    db.insert_buffered("measurements", &batch(&rows)?)?;

    // The pump and the valve in the first hour.
    let hour = db
        .select(&["time", "sensor", "value"])
        .from("measurements")
        .filter(Filter::between("time", 0, 3_599_999))
        .filter(Filter::eq("sensor", "pump").or(Filter::eq("sensor", "valve")));
    for rows in block_on(hour.execute())? {
        let times = rows["time"].as_primitive::<Int64Type>();
        let sensors = rows["sensor"].as_string::<i32>();
        let values = rows["value"].as_primitive::<Float64Type>();
        for i in 0..rows.num_rows() {
            println!("{} {} {}", times.value(i), sensors.value(i), values.value(i));
        }
    }

    // Both answers come from the same data, even if others are writing.
    let now = db.create_executor("measurements")?;
    let pump = [Filter::eq("sensor", "pump")];
    let values = block_on(now.count(&pump))?;
    let largest = block_on(now.max_f64(&pump, "value"))?;
    assert_eq!((values, largest), (2, Some(21.0)));

    // Delete everything that the sensor `test` recorded.
    let test = db.select(&["__row_id"]).from("measurements").filter(Filter::eq("sensor", "test"));
    for rows in block_on(test.execute())? {
        db.delete_rows("measurements", rows["__row_id"].as_primitive::<UInt64Type>().values())?;
    }
    assert_eq!(block_on(db.select_all("measurements").count())?, 3);

    // Write new rows and corrections to the Parquet files. Then delete the
    // files that were replaced more than an hour ago.
    db.compact("measurements")?;
    db.collect_garbage("measurements", Duration::from_secs(3600))?;

    let compaction = db.start_auto_compaction("measurements", AutoCompactionConfig::default());
    if let Some(error) = compaction.last_error() {
        eprintln!("the last compaction failed: {error}");
    }
    assert!(compaction.is_running());

    let runtime = tokio::runtime::Runtime::new()?;
    assert_eq!(runtime.block_on(highest(Arc::new(db)))?, Some(21.0));
    Ok(())
}
