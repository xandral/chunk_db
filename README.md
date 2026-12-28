# ChunkDB

An embedded Rust library that archives sensor measurements in open Parquet files.

- **Saved when the call returns.** A new measurement is on disk, visible to
  queries, and survives a crash of the program.
- **Easy to correct.** Single rows can be changed or deleted at any time.
- **Open to other programs.** DuckDB, pandas and anything else that reads Parquet
  can open the archive, even while your program is writing.

A table is a grid of files, one for each time window and group of sensors. A
query opens only the files that can contain its answer.

> **Experimental.** ChunkDB has not been used in production, and its API and file
> layout can still change. It is developed by a person together with Claude
> (Anthropic).

[Quickstart](#quickstart) · [Examples](#examples) ·
[Choosing the grid](#choosing-the-grid) ·
[Guarantees and limits](#guarantees-and-limits) ·
[Compared with DuckDB](#compared-with-duckdb) · [Documentation](#documentation)

## Is it for you?

**Yes**, if one program records measurements, corrects some of them later and
reads selected periods, and other programs need the data too.

**No**, if you need SQL, joins or totals over the whole archive: use
[DuckDB](https://duckdb.org), which can also read these files. If several
programs write the same table, use a database server.

## Quickstart

Add the library to a Rust project (1.91 or later):

```toml
[dependencies]
chunk_db = { git = "https://github.com/xandral/chunk_db" }
arrow = "53"      # the version used by the library
futures = "0.3"   # to wait for a query without an async runtime
```

Record three measurements and read them back:

```rust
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
```

```text
2 values
maximum Some(21.0)
```

Run it again and it finds 4 values: the first ones are still there. In this
repository the same program is `cargo run --example quickstart`.

A column can be `Int8` to `Int64`, `UInt8` to `UInt64`, `Float32`, `Float64`, `Utf8`,
`Bool`, `Date32` or `Timestamp`, in microseconds.

## Examples

These continue the quickstart. The complete program, with the imports, is
[`examples/sensor_archive.rs`](examples/sensor_archive.rs). `batch` stands for a
function that builds a `RecordBatch` from rows of time, sensor and value. In an
`async` function, `.await` takes the place of `block_on`.

### Record continuously

```rust
// Every write is synced to the disk. The rows move to the Parquet files
// every 10,000 and at the end.
let config = StreamConfig { buffer_capacity: 10_000 };
let mut recorder = db.stream_inserter("measurements", config)?;
for second in 0..60 {
    let time = second * 1000;
    recorder.write(&batch(&[(time, "pump", 20.5), (time, "valve", 1.0)])?)?;
}
recorder.close()?;
```

### Query

```rust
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
```

The filters are `eq`, `neq`, `gt`, `gte`, `lt`, `lte` and `between`. Several
`filter` calls must all hold. Text and Boolean columns support `eq` and `neq`
only, unsigned columns need a `u64` value, and `Date32` columns have no filters.

### Correct and delete

```rust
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
```

A correction cannot move a row to another file, that is to another group of
sensors or time window. Delete the row and insert it again.

### Read the files with other programs

The folder also holds files that have been replaced, so reading all of it would
count some rows twice. `manifest.json` lists the current ones.

DuckDB:

```sql
SET VARIABLE files = (
    SELECT list('db/measurements/' || file.path)
    FROM (SELECT unnest(files) AS file FROM read_json('db/measurements/manifest.json')));

SELECT sensor, avg(value) FROM read_parquet(getvariable('files')) GROUP BY sensor;
```

Python with pandas:

```python
import json
from pathlib import Path
import pandas as pd

table = Path("db/measurements")
files = json.loads((table / "manifest.json").read_text())["files"]
data = pd.concat(pd.read_parquet(table / file["path"]) for file in files)
```

Rows still in the buffer and pending corrections are not in the files yet. The
next example writes them.

### Keep the archive tidy

```rust
// Write what is buffered or corrected into the Parquet files, then remove
// the files that were replaced more than an hour ago.
db.compact("measurements")?;
db.collect_garbage("measurements", Duration::from_secs(3600))?;

// Or compact in the background, whenever enough changes are waiting.
let compaction = db.start_auto_compaction("measurements", AutoCompactionConfig::default());
```

If other programs read the files, keep the replaced ones for longer than their
longest read.

## Choosing the grid

The grid is decided when the table is created and cannot change later.

- **Time window and groups.** Choose them so that a file holds at least tens of
  thousands of rows: many small files are slow and take more space. For example,
  100 sensors that record every second make 360,000 rows an hour. With 4 groups
  that is about 90,000 rows per file.
- **Columns.** A time window needs an `Int64` or `Timestamp` column. A group needs
  text, integers or Booleans. Neither column can contain nulls.
- **Unit of the window.** It is the unit of the column. For a `Timestamp` column it
  is seconds.
- **Identifiers.** By default ChunkDB numbers the rows, so sensors can measure at
  the same instant. If you identify them by a text or by several columns, also set
  `.chunk_rows(u64::MAX)`. With the default nearly every row would get a file of
  its own.
- **Uneven sensors.** `.max_cell_rows(100_000)` splits the files that grow beyond
  that number of rows.

The architecture page explains [why](docs/architecture.md#choosing-the-grid).

## Guarantees and limits

**What you can count on**

- A write that has returned is synced to the disk. After a crash of the program,
  the next `open` finds it.
- Each call is applied whole or not at all, in one table.
- Queries never wait for a write. They see the table before or after it.
- `open` refuses an incomplete copy, or a database written by a newer version of
  the library, without changing it.

**What to keep in mind**

- One process at a time opens a database. Writes to the same table take turns.
- Query results must fit in memory.
- Replaced files stay on disk until `collect_garbage`.
- Power loss, network drives, Windows, archives larger than memory and runs of
  several days have not been tested. Keep a copy of data that matters.

## Compared with DuckDB

25.2 million measurements of 17 industrial sensors on a Mac laptop, December
2026. Two threads, data in memory, every commit synced to the disk.

| | ChunkDB | DuckDB 2.0.1 |
|---|---:|---:|
| Size on disk | **53 MiB** | 144 MiB |
| Add 73 measurements | **5.0 ms** | 6.9 ms |
| Correct one measurement | 7.0 ms | **4.0 ms** |
| Read 10 seconds of all sensors | 0.8–1.0 ms | **0.6 ms** |
| Read 1 hour of one sensor | 38–40 ms | **6.1 ms** |
| Sum everything | 154–174 ms | **6.0–6.5 ms** |

DuckDB reads faster, above all long periods. ChunkDB takes less space on this
data, which has few distinct values, and keeps the files open to other
programs: a DuckDB file cannot be opened by another process while it is being
written. The [benchmarks](benchmarks/README.md) explain how to repeat the
measurements.

## Documentation

- [Architecture](docs/architecture.md): how it works, from a row to a crash
- [Changelog](CHANGELOG.md): what changed, and how to upgrade a database
- [Examples](examples/README.md): all the programs that can be run
- [Benchmarks](benchmarks/README.md): results and how to repeat them
- `cargo doc --open`: the API

To work on the library: `cargo test` runs all the tests, `cargo build` the library
alone.
