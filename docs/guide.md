# Guide

How to use ChunkDB, in the order in which you will need it. If you have not tried it
yet, start from the [quickstart](../README.md#quickstart).

- **Once:** [Design the table](#design-the-table)
- **Every day:** [Save](#save) · [Read](#read) ·
  [Correct and delete](#correct-and-delete) · [Share the files](#share-the-files)
- **Now and then:** [Keep it tidy](#keep-it-tidy) ·
  [Back up and upgrade](#back-up-and-upgrade)
- **Good to know:** [Guarantees](#guarantees) · [Limits](#limits) ·
  [When something goes wrong](#when-something-goes-wrong)

The Rust code comes from [`examples/guide.rs`](../examples/guide.rs), a program that
you can run.

---

## Design the table

Take your time here. The columns of a table, and its division into files, cannot be
changed later.

### The columns

`add_column` takes a name, a type, and `true` if the values can be missing. The types
are `Int8` to `Int64`, `UInt8` to `UInt64`, `Float32`, `Float64`, `Utf8` for text,
`Bool`, `Date32` and `Timestamp`, in microseconds.

### The files

These lines of the quickstart decide how the rows are divided into files:

```rust
.add_range_dimension("time", 3_600_000) // one file for each hour
.add_hash_dimension("sensor", 4) // and each of 4 groups of sensors,
.chunk_rows(1_000_000) // of at most a million rows
```

ChunkDB is fast when a query opens few files. Every file has a cost, though, so each
should hold **at least tens of thousands of rows**. Count them before you decide:

```text
rows in a file = rows in a period / groups

100 sensors, one reading per second, periods of one hour, 4 groups:
360,000 / 4 = 90,000 rows in a file
```

| Setting | Start from | If too small | If too large |
|---|---|---|---|
| Period | the period that you usually read, or more | many small files | queries open larger files than they need |
| Groups of sensors | 2 to 8 | each file mixes many sensors | many small files |
| `chunk_rows` | 1,000,000 | many small files | later writes may rewrite larger files |

- The period is in the unit of its column: milliseconds in the quickstart. With a
  `Timestamp` column it is in seconds.
- The column of the period is an `Int64` or a `Timestamp`. The one of the groups is a
  text, an integer or a Boolean. Their values cannot be missing.
- If a few sensors record much more than the others, add `.max_cell_rows(100_000)`. The
  files that grow beyond that number of rows are divided further.
- With hundreds of columns, `.add_column_group(vec!["a", "b"])` keeps some of them in
  files of their own. Usually it is not needed.

### The identifier of a row

Every row has a number, `__row_id`, that you use to correct it or delete it. Normally
ChunkDB assigns it, and saving the same measurement twice makes two rows.

If saving it again must replace the old value, say which columns tell one row from
another:

```rust
// One value for each sensor and instant: saving it again replaces it.
db.create_table(
    TableBuilder::new("readings", path)
        .add_column("time", "Int64", false)
        .add_column("sensor", "Utf8", false)
        .add_column("value", "Float64", true)
        .with_composite_key_as_row_id(vec!["time", "sensor"])
        .add_range_dimension("time", 3_600_000)
        .add_hash_dimension("sensor", 4)
        .build(),
)?;
```

- When the key is a text or several columns, as here, leave `chunk_rows` out. Only the
  period and the groups divide the rows.
- If the key is one integer column, use `.with_primary_key_as_row_id("id")` and choose
  `chunk_rows` as above.
- **The time alone is not a key** if two sensors can be read at the same instant. The
  second row would replace the first without an error, or be refused.
- Only `insert` replaces a row. `insert_buffered` refuses a key that already exists.

`create_table` can stay at the beginning of your program. If the table is already
there, and is the same, it does nothing.

### The definition in a file

`create_table_from_yaml` reads the definition from a file. This is the table of the
quickstart:

```yaml
name: measurements
columns:
  - {name: time, data_type: Int64}
  - {name: sensor, data_type: Utf8}
  - {name: value, data_type: Float64, nullable: true}
partitioning:
  range_dimensions: [{column: time, chunk_size: 3600000}]
  hash_dimensions: [{column: sensor, num_buckets: 4}]
  chunk_rows: 1000000
storage: {base_path: db}
```

Add `primary_key: true` to the columns that tell one row from another, if there are any.

## Save

| Call | When to use it | When the Parquet files are written |
|---|---|---|
| `insert_buffered` | a few rows at a time | later, by `compact` or `flush_hot_buffer` |
| `stream_inserter` | to record without stopping | every `buffer_capacity` rows, and at the end |
| `insert` | to import many rows | at once |

With all of them, when the call returns the rows are on disk and every query sees them.
Until they reach the Parquet files, the rows are in a log that is read again when the
database is opened. So nothing is lost if your program ends without calling `close`.

- Give all the columns of the table, in any order.
- Each call to `insert_buffered` or `update_rows` syncs the log once for the whole
  batch. If several rows are ready together, send them in one call. The stream
  buffer controls when Parquet files are written. It still syncs each batch.
- A call is saved whole or not at all.

The README shows [a program that records](../README.md#record-a-machine).

## Read

```rust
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
```

The result is a list of [Arrow](https://docs.rs/arrow/53) tables. Their rows are in no
particular order, and all of them must fit in memory. `select_all("measurements")` takes
every column, and `limit(n)` gives at most `n` rows.

### Filters

| Type of the column | Filters |
|---|---|
| numbers, `Timestamp` | `eq`, `neq`, `gt`, `gte`, `lt`, `lte`, `between` |
| `Utf8`, `Bool` | `eq`, `neq` |
| `Date32` | none |

- If you call `filter` several times, all the conditions must hold. For alternatives
  use `or`, as above.
- `between` includes both ends.
- The value must have the type of the column: `5_u64` for unsigned columns, `0.1_f32`
  for `Float32`, microseconds for `Timestamp`.
- A missing value never matches, not even with `neq`.

### Totals

`count()` gives the number of rows, and `avg` the average of any column of numbers. For
integers there are `sum`, `min` and `max`, for decimals `sum_f64`, `min_f64` and
`max_f64`.

If there are no rows, `avg` and the sums are 0, while the minimum and the maximum are
`None`.

### What makes a query fast

- A condition on the period, and `eq` on the column of the groups. They decide which
  files are opened, but only outside of an `or`.
- Few columns. The others are not read from the disk.

### Several questions about the same data

Each query sees the data of the moment when it starts. To ask several questions about
the same moment, use one executor:

```rust
// Both answers come from the same data, even if others are writing.
let now = db.create_executor("measurements")?;
let pump = [Filter::eq("sensor", "pump")];
let values = block_on(now.count(&pump))?;
let largest = block_on(now.max_f64(&pump, "value"))?;
```

### In an async program

Queries are futures, but they keep their thread busy until they finish. In a server run
them where that is allowed:

```rust
async fn highest(db: Arc<ChunkDb>) -> Result<Option<f64>, Box<dyn std::error::Error>> {
    let query = move || block_on(db.select_all("measurements").max_f64("value"));
    Ok(tokio::task::spawn_blocking(query).await??)
}
```

## Correct and delete

**To correct**, read the rows together with `__row_id`, change them, and give them back
whole to `update_rows`. The README has
[a complete example](../README.md#correct-a-sensor-that-reads-too-high).

**To delete**, the identifiers are enough:

```rust
// Delete everything that the sensor `test` recorded.
let test = db.select(&["__row_id"]).from("measurements").filter(Filter::eq("sensor", "test"));
for rows in block_on(test.execute())? {
    db.delete_rows("measurements", rows["__row_id"].as_primitive::<UInt64Type>().values())?;
}
```

- Your queries see the change at once. Other programs see it after `compact`.
- If one identifier does not exist, the call fails and changes nothing.
- A correction cannot move a row to the file of another period or group of sensors.
  Delete the row and save it again.

## Share the files

Any program can read the files of a table, even while yours is recording. There is one
rule: **start from `manifest.json`**, which lists the current files. The folder also holds
files that have been replaced, and some rows would count twice.

DuckDB, from its command line:

```sql
SET VARIABLE files = (
    SELECT list('db/measurements/' || file.path)
    FROM (SELECT unnest(files) AS file FROM read_json('db/measurements/manifest.json')));

SELECT sensor, avg(value) FROM read_parquet(getvariable('files')) GROUP BY sensor;
```

Python with pandas alone. The README shows
[the same with DuckDB](../README.md#open-the-archive-in-python):

```python
import json
from pathlib import Path
import pandas as pd

table = Path("db/measurements")
files = json.loads((table / "manifest.json").read_text())["files"]
data = pd.concat(pd.read_parquet(table / file["path"]) for file in files)
```

- The files contain what has been written to Parquet. Rows that are still in the log,
  and corrections that have not been compacted, are missing. `compact` adds them.
- The rows of one call reach the files together. A program can find an older state, but
  never a part of a correction.
- For a short period, query from your program: ChunkDB already knows which files to open,
  while DuckDB looks into all of them. For SQL, and for totals over the whole archive, use
  DuckDB. The [benchmarks](../benchmarks/README.md#duckdb-on-the-files-of-chunkdb) compare
  the two.
- Never change or delete the files yourself.
- If the table has groups of columns, each file has the columns of one group. Join them
  on `__row_id`.

## Keep it tidy

```rust
// Write new rows and corrections to the Parquet files. Then delete the
// files that were replaced more than an hour ago.
db.compact("measurements")?;
db.collect_garbage("measurements", Duration::from_secs(3600))?;
```

**`compact`** is useful after many corrections, because queries become faster, and before
other programs read the files. After a large correction call it at a quiet moment.
Otherwise the next write to the files may have to do that work, and take longer. It can
also run by itself:

```rust
let compaction = db.start_auto_compaction("measurements", AutoCompactionConfig::default());
if let Some(error) = compaction.last_error() {
    eprintln!("the last compaction failed: {error}");
}
```

It looks every 30 seconds, and acts when 50 calls of `insert_buffered` are waiting, or 50
corrections of the same block of `chunk_rows` rows, or 500 calls in all. It stops when the
database is closed.

**`collect_garbage`** frees space. Files are never changed: each write makes a new
version, and the old one stays on disk until you call this. The time tells how long to
keep a file after it has been replaced. It must be longer than the longest read of the
other programs. Your own queries are always safe.

## Back up and upgrade

Close the database, then copy its whole folder: `catalog`, `wal` and the tables belong
together. A copy made while the program is running can be incomplete. To restore, put
the whole folder back, in an empty place.

`open` refuses a copy with a missing or shortened file, or with parts of different
moments, and changes nothing in the tables. It cannot notice one thing: if the end of the
log is missing, so are the last changes.

Before you use a new version of the library, make a copy and read
[how to upgrade](../CHANGELOG.md#upgrading-a-database). An older version must not open
the database again.

## Guarantees

- **Saved means on disk.** After a crash of your program, the next `open` finds every
  write that had returned.
- **All or nothing.** The rows of one call become visible together. There are no
  transactions over several calls or several tables.
- **Reading never waits.** Queries do not wait for writes, and see the table before or
  after each of them.
- **Files are never changed.** A program that is reading one can finish undisturbed.

## Limits

- One process at a time opens a database. Its threads can share it, and take turns when
  they write to the same table. While waiting rows are being written to the Parquet files,
  new ones for that table wait too.
- The result of a query must fit in memory.
- There are no joins, sorting or grouping. DuckDB can do them on the files.
- Long periods are read more slowly than in a DuckDB database. See the
  [benchmarks](../benchmarks/README.md).
- Not tested: power loss, failing disks, network drives, Windows, archives larger than
  memory, runs of several days.

## When something goes wrong

| The error says | What happened | What to do |
|---|---|---|
| `could not acquire lock` | the database is already open, in another program or in yours | open it once and share it between threads |
| `already exists with a different configuration` | the table was created with another definition. The error tells the first difference | use the same definition, or a new table |
| `nearly every row … would have its own file` | the key is a text or several columns, and `chunk_rows` is small | leave `chunk_rows` out |
| `table directory already in use` | there is already a folder with the name of the new table | use another name |
| `Incomplete database` | a part is missing, damaged, or of another moment. The error tells which | restore the whole copy, or see [below](#a-part-of-the-database-is-missing) |
| `corrupt WAL frame` | the log is damaged, for example by a failing disk | as above. The opening has left the log as it was |
| `the database uses format` | a newer version of the library wrote it | use that version |
| `update moves __row_id`, `insert moves __row_id` | the new values belong to the file of another period or group | delete the row and save it again |
| `would replace an existing ID`, `duplicate ID in hot buffer`, `duplicate __row_id` | the key is already there, or twice in the same call | give each key once, and use `insert` to replace a row |
| `automatic flush failed` | the rows are saved, but `stream_inserter` could not write them to the Parquet files | do not save them again. Remove the cause, such as a full disk, and call `flush` |
| `manifest.json is not up to date` | the files are written, but other programs still find the previous ones | remove the cause, such as a full disk, and repeat the call |
| `no live row with __row_id` | the row does not exist, or has been deleted | read the identifiers again |
| `null in required column` | the column was declared with `false` | fill the value |
| `integer aggregate on a floating-point column` | `sum`, `min` and `max` are for integers | use `sum_f64`, `min_f64`, `max_f64` |
| `unsupported filter` | the value does not have the type of the column | see [filters](#filters) |

### Everything is slow, with thousands of small files

The table is divided too finely. If its key is a text or several columns, and it was
created before release 0.6.1, nearly every row has a file of its own. Create a new table as
described in [the files](#the-files), read the rows of the old one with `select`, and save
them in the new one with `insert`.

### A part of the database is missing

If you have no other copy, save the rows that remain. The Parquet files can be read without
the library:

```python
import json
from pathlib import Path
import pandas as pd

table = Path("db/measurements")
files = json.loads((table / "manifest.json").read_text())["files"]
found = [table / file["path"] for file in files if (table / file["path"]).exists()]
data = pd.concat(pd.read_parquet(file) for file in found)
data.to_parquet("remaining.parquet")
```

Then save them in a new database. What was only in the log is lost.
