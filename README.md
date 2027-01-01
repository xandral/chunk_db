# ChunkDB

**Save sensor measurements from a Rust program, correct them when you need to, and
open them with any tool that reads Parquet.**

ChunkDB runs inside your program. It keeps recent changes in a log on disk and
groups [Parquet](https://parquet.apache.org/) files by time and sensor.

```mermaid
flowchart LR
    program["Your program"] -->|save, correct, query| chunkdb["ChunkDB"]
    chunkdb --> files[("Parquet files")]
    files --> duckdb["DuckDB"]
    files --> pandas["pandas"]
    files --> other["Other tools"]
```

> **Experimental.** ChunkDB has not been used in production, and its API and file
> layout can still change. It is developed by a person together with Claude (Anthropic).

## Goals

- **Keep what you save.** When a write returns, the data is on disk. If your program
  crashes, it is still there.
- **Make corrections easy.** Sensors drift and fail. Any row can be changed or deleted.
- **Keep the data open.** Other programs can read the published files while you record.
- **Read only what is needed.** A query opens only the files that can contain its answer.

One process at a time can open a ChunkDB database. For SQL, joins and totals,
other programs can read the published files with [DuckDB](https://duckdb.org).

## Quickstart

With Rust 1.91 or later, add this to `Cargo.toml`:

```toml
[dependencies]
chunk_db = { git = "https://github.com/xandral/chunk_db" }
arrow = "53"     # tables in memory
futures = "0.3"  # to wait for a query
```

This program saves three measurements, reads them back and publishes them to Parquet.

```rust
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
```

```text
pump: 2 values, average 20.75
```

Run it again and it finds four pump readings. This table gives each new row a fresh ID.
For a large initial import, use `db.insert("measurements", &batch(&rows)?)?` in place
of `insert_buffered` to write the batch directly to Parquet.

## Usage

| To | Call |
|---|---|
| save a few rows | `insert_buffered` |
| record without stopping | `stream_inserter` |
| import many rows | `insert` |
| read | `select`, `from`, `filter`, `execute` |
| count and summarize | `count`, `avg`, `sum_f64`, `min_f64`, `max_f64` |
| correct or delete | `update_rows`, `delete_rows` |
| write everything to the Parquet files | `compact` |
| delete the files that have been replaced | `collect_garbage` |

The [guide](docs/guide.md) explains all of them, and
[how to divide a table into files](docs/guide.md#design-the-table). Read that part
before you create your own table, because the division cannot be changed later.

## Practical examples

They continue the quickstart, with the same table and `batch` function. They need two
more imports, `chunk_db::write::StreamConfig` and `arrow::compute::kernels::numeric::sub`.
The complete program is [`examples/sensor_archive.rs`](examples/sensor_archive.rs).

### Record a machine

```rust
// Every write is saved at once. The rows also go to the Parquet files,
// every 10,000 and at the end.
let config = StreamConfig { buffer_capacity: 10_000 };
let mut recorder = db.stream_inserter("measurements", config)?;
for second in 0..600 {
    let time = second * 1000;
    recorder.write(&batch(&[(time, "pump", 22.5), (time, "valve", 1.0)])?)?;
}
recorder.close()?;
```

### See what happened before a stop

```rust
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
```

### Correct a sensor that reads too high

```rust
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
```

### Open the archive in Python

Call `compact` to include pending changes. Read the files in `manifest.json` only.
The folder also holds old versions, so scanning it can count rows twice.

```python
import duckdb, json

table = "db/measurements"
with open(f"{table}/manifest.json") as manifest:
    files = [f"{table}/{file['path']}" for file in json.load(manifest)["files"]]

data = duckdb.read_parquet(files)
duckdb.sql("SELECT sensor, avg(value) AS average FROM data GROUP BY sensor").show()
frame = data.df()  # the same rows for pandas
```

## Before you rely on it

Power loss, Windows, network drives, archives larger than memory and runs of several days
have not been tested. Keep a copy of the data, and read the [limits](docs/guide.md#limits).

## Documentation

- [Guide](docs/guide.md): every feature, and what to do when something goes wrong
- [Architecture](docs/architecture.md): how it works inside, and why
- [Benchmarks](benchmarks/README.md) compare storage, imports, corrections and reads by workload.
- [Changelog](CHANGELOG.md): what changed, and how to upgrade

## License

[MIT](LICENSE): you can use ChunkDB in any program, also a commercial one.
