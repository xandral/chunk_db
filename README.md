# ChunkDB

An embedded Rust library that archives sensor measurements in open Parquet
files. It writes one file per time window and group of sensors, so a query for
"these sensors in this hour" opens only the files that can contain the answer.
New measurements and corrections are durable and visible when the call returns.
The files can be read by DuckDB, pandas, Spark or anything else that reads
Parquet, without this library.

> **Experimental.** APIs and formats can still change, and it has not been used
> in production. See [what has been verified](#what-has-been-verified) and the
> [limitations](#known-issues-and-limitations).
>
> **AI-assisted development.** Implementation, benchmarks and documentation
> were developed by a human developer together with Claude (Anthropic).

**When it fits:** one process records measurements, corrects some of them
later, reads recent or selected windows, and other programs need the files.

**When it does not:** for SQL, joins and totals over the whole archive use
[DuckDB](https://duckdb.org), also directly on these files. For many writers or
several processes that write the same table use a database server. The
[comparison](#compared-with-duckdb) shows where each one is faster.

The partitioning is inspired by the [Zarr](https://zarr.dev/) chunked arrays:
a table is a grid of files, each identified by a multi-dimensional coordinate.

- [Getting started](#getting-started) · [Reading the files with other programs](#reading-the-files-with-other-programs) · [Query API](#query-api)
- [Durability and concurrency](#durability-and-concurrency) · [Upgrading](#upgrading-an-existing-database)
- [How it works](#core-idea) · [Limitations](#known-issues-and-limitations) · [Release notes](docs/release-0.6-robustness.md) · [Design](docs/design.md) (Italian)

---

## Getting started

```rust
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

// `batch` is an Arrow RecordBatch with time, sensor and value.
// It is on disk and visible to queries when the call returns.
db.insert_buffered("measurements", &batch)?;

let pump = db.select_all("measurements").filter(Filter::eq("sensor", "pump"));
let maximum = block_on(pump.max_f64("value"))?;

// Write what is buffered or corrected into the Parquet files, then remove
// the files replaced more than an hour ago.
db.compact("measurements")?;
db.collect_garbage("measurements", Duration::from_secs(3600))?;
```

[`examples/sensor_archive.rs`](examples/sensor_archive.rs) is the complete
program, with a correction: `cargo run --example sensor_archive`. Queries are
futures that need no runtime: `futures::executor::block_on` is enough, and
Tokio works too. Table definitions are saved in the database and loaded by
`ChunkDb::open`.

Choose time windows and sensor groups so that a file holds at least tens of
thousands of rows. Many small files take more space and are slower to read. The default grid
is fixed. `.max_cell_rows(n)` makes files that outgrow `n` rows split, which
helps when some sensors measure much more than others.

### Reading the files with other programs

Do not read the whole folder. It also holds files that have been replaced but
not yet removed, and some rows would be counted twice. `manifest.json` lists the
current files:

```sql
-- DuckDB
SET VARIABLE files = (
    SELECT list('db/measurements/' || file.path)
    FROM (SELECT unnest(files) AS file
          FROM read_json('db/measurements/manifest.json')));
SELECT sensor, avg(value) FROM read_parquet(getvariable('files')) GROUP BY sensor;
```

```python
import json
from pathlib import Path
import pyarrow.dataset as ds

table = Path("db/measurements")
manifest = json.loads((table / "manifest.json").read_text())
data = ds.dataset([str(table / f["path"]) for f in manifest["files"]])
```

- The manifest is replaced atomically, so a reader finds one complete list.
- Buffered rows and pending corrections are not in the files. `compact` writes
  them.
- A program that is reading needs its files to stay. Give `collect_garbage` a
  minimum age longer than the longest read. The age counts from the moment a
  file leaves the manifest.
- With several [column groups](#2-column-groups-vertical-partitioning) each file
  holds some of the columns. `column_group` tells which: read each group and
  join them on `__row_id`.

### Corrections and buffered writes

```rust
// Update rows (the batch carries __row_id and all table columns) or delete
// them by __row_id. Each call is one synced log record and one commit.
db.update_rows("measurements", &corrected)?;
db.delete_rows("measurements", &[row_id_a, row_id_b])?;

// Buffered inserts need new identities. Corrections also reach the rows that
// are still in the buffer, without writing it to Parquet.
db.insert_buffered("measurements", &batch)?;
db.flush_hot_buffer("measurements")?;

// The same through a handle that writes the files every `buffer_capacity` rows.
let mut stream = db.stream_inserter("measurements", StreamConfig::default())?;
stream.write(&batch)?;
stream.close()?;

// Compact in the background when enough corrections are pending.
let compaction = db.start_auto_compaction("measurements", AutoCompactionConfig::default());
```

Each `insert`, `insert_buffered`, `update_rows` or `delete_rows` call publishes
one logical change to one table. A transaction spanning several calls or tables
is outside the API. Direct inserts replace matching IDs in the same leaf.
Buffered inserts require new IDs. Duplicate IDs in a batch, updates or deletes
targeting absent rows, and changes that would move an existing ID between cells
return an error. To relocate a row, delete and insert it in two separate calls.
Readers can observe the gap between them.

A `StreamInserter` can return `ChunkDbError::BufferedCommit` if a write was
journaled and the automatic flush failed. Retry the flush alone in this case.

### Durability and concurrency

- A successful write has been synced to the disk, with `F_FULLFSYNC` on macOS.
  After an abrupt exit the log is replayed on open.
- A table has one writer at a time. Queries never wait for it: they see the
  table before or after each change, never in the middle.
- One process opens a database at a time. A second one gets an error, but can
  read the files through the manifest.
- `ChunkDb::open` refuses, without changing anything, a database written in a
  more recent format, or a copy that lacks its log or catalog.
- Merged cells are cached in memory up to 64 MiB. Query results are built in
  memory.

### What has been verified

The tests compare the engine with independent models of the data, stop the
process at each step of every write operation, and read while others write.
They run on local disks. Power loss, network filesystems, failing hardware,
archives larger than memory and runs of several days have not been tested.

### Upgrading an existing database

Stop the program and copy the entire database directory, including
`wal/patches.wal`. The first open scans the ID column of live Snowflake chunks
and checks buffered rows before checkpointing an old log. Allow extra time for
this scan. Do not open the database with an older version afterwards: it can
discard pending changes. Use the copy to go back.

Each table needs its own directory. Creating a table refuses a directory that
holds anything else than what an interrupted creation leaves. Opening a
database rejects aliases and symlinks in table or chunk directories. Garbage
collection checks the directory again before removing files.

---

## Core idea

### From Zarr to tables

Zarr stores N-dimensional arrays as a grid of chunks. A 2D array with shape
`(10000, 200)` and chunk shape `(1000, 50)` produces a 10x4 grid; reading
slice `[2000:3000, 50:100]` touches exactly one chunk.

ChunkDB attempts to apply this to tabular data. A table with 1M rows, 30
columns, 50 sensors, and hourly timestamps is split across four axes:

```
               col_group 0          col_group 1          col_group 2
             (id,ts,sensor)      (value1..value10)    (value11..value30)
            ┌───────────────┐   ┌───────────────┐   ┌───────────────┐
row_bucket 0│               │   │               │   │               │
            ├───────────────┤   ├───────────────┤   ├───────────────┤
row_bucket 1│               │   │               │   │               │
            ├───────────────┤   ├───────────────┤   ├───────────────┤
row_bucket 2│     ...       │   │     ...       │   │     ...       │
            └───────────────┘   └───────────────┘   └───────────────┘

  At base level, each cell is further split by:
    hash_bucket[0]  = xxh3(sensor_id) % 50
    range_bucket[0] = floor(timestamp / 3600)

  An overloaded cell can refine one axis locally:
    hash modulus  -> 50 * 2^local_level
    range width   -> 3600 / 2^local_level
```

A query like `SELECT value1 WHERE sensor_id = 'sensor_3' AND timestamp
BETWEEN 7200 AND 10800` would ideally read only files at the intersection of
the matching hash bucket, range bucket(s), and column group — skipping
everything else at the metadata level without I/O.

### The chunk coordinate

Every Parquet file on disk is identified by a coordinate plus the local depth
of each adaptive axis:

```
ChunkCoordinate {
    row_bucket:    u64,        // floor(row_id · 2^level / chunk_rows)
    level:         u16,        // adaptive row grid refinement level (0 = base grid)
    col_group:     u16,        // which column subset
    hash_buckets:  Vec<u64>,   // one per hash dimension
    range_buckets: Vec<u64>,   // one per range dimension
    hash_levels:   Vec<u16>,   // local depth per hash dimension
    range_levels:  Vec<u16>,   // local depth per range dimension
}
```


**Important**: while the dimensions are logically independent (each has its own
bucketing rule), they interact in practice. The actual rows in a chunk are
determined by the **intersection** of all dimensions. For example, with
`chunk_rows = 100,000` and `hash_buckets = 50`, a chunk is addressed by
(row_bucket, hash_bucket, ...) — but if a particular sensor only appears 200
times in that row bucket, the resulting Parquet file will contain only 200 rows,
not 100,000. With `.max_cell_rows(n)`, the **adaptive multidimensional grid**
can split an overflowing logical cell along row, hash or range. It measures the
next-level distributions, selects the best-balanced axis and prefers a local
hash/range split when it is close to the best row split. The shape is persisted
and routing descends it by formula after reopen.

This solves overfull cells, but not every small-file case. A level-zero grid
that is already too fine can create many underfilled cells without triggering
any split; the current merge only reverses previous local splits and cannot
coalesce arbitrary base buckets. See the measured verdict in
[docs/decisive-tests-and-verdict.md](docs/decisive-tests-and-verdict.md).



---

## Chunking algorithm

### 1. Row bucketing

Each row has a `__row_id` (see [Row ID strategies](#row-id-strategies)).
For numeric columns (e.g., timestamps, dates), the value is first mapped to
an ordered u64 via `i64_to_ordered_u64()` (XOR with sign bit), then bucketed:

```
row_bucket = i64_to_ordered_u64(row_id) / chunk_rows
```

This preserves the natural ordering of the original values, including negative
ones (e.g., dates before 1970-01-01). With `chunk_rows = 100_000` and a
timestamp-based row ID, rows with nearby timestamps land in the same bucket,
providing temporal locality.

With `.max_cell_rows(n)`, row is one candidate split axis:
`row_bucket = floor(row_id · 2^level / chunk_rows)`, with children `2b` and
`2b+1` at `level+1`. A row split applies to the whole row leaf and copies its
local hash/range topology into both children. Without `max_cell_rows` every
axis stays at level zero. See
[docs/release-0.5-adaptive-multidimensional-grid.md](docs/release-0.5-adaptive-multidimensional-grid.md).

### 2. Column groups (vertical partitioning)

Columns are optionally split into groups. Each group is stored in a separate
Parquet file with a shared `__row_id` column used as the join key.

```
Group 0: __row_id, id, timestamp, sensor_id
Group 1: __row_id, value1, value2, ..., value10
Group 2: __row_id, value11, value12, ..., value30
```

A query that only needs `value1` reads only Group 1 files. A query spanning
multiple groups triggers a vertical join (inner join on `__row_id`).

### 3. Hash dimensions

A hash dimension partitions rows by the hash of a column value:

```
bucket = xxh3_64(value.as_bytes()) % num_buckets
```

A filter `sensor_id = 'sensor_3'` computes
the bucket, allowing the query engine to skip non-matching chunks. Multiple
hash dimensions are supported (the coordinate stores one bucket per dimension).
Inside an overflowing cell, a hash split doubles only that axis's local
modulus: `num_buckets * 2^hash_level` (extendible hashing).

### 4. Range dimensions

A range dimension partitions rows by value intervals:

```
bucket = i64_to_ordered_u64(value.div_euclid(chunk_size))
```

`div_euclid` (floor division) groups values into aligned intervals, and
`i64_to_ordered_u64` (the same XOR sign-bit mapping used by row bucketing)
converts the signed bucket index to an ordered u64. Negative values
(e.g., timestamps before epoch) land in contiguous, correctly ordered buckets.
A filter `timestamp BETWEEN 3600 AND 7200` maps to a set of overlapping
buckets, and only those chunks are read. A local range split increases that
coordinate's resolution using
`floor(value * 2^range_level / chunk_size)`; pruning compares each coordinate
at its own level.

### On-disk layout

```
<base_path>/
├── FORMAT               <-- version of this layout
├── <table_name>/
│   ├── manifest.json    <-- current files, for other programs
│   ├── chunks/
│   │   ├── chunk_r0_c0_h7_rg4610_v1.parquet
│   │   ├── chunk_r0_c1_h7_rg4610_v1.parquet
│   │   ├── chunk_r5_l2_c0_h3_hl1_rg4611_rgl2_v2.parquet
│   │   └── ...
├── catalog/             <-- sled KV store
├── wal/
│   └── patches.wal      <-- write-ahead log (updates/deletes + hot buffer)
```

Filename format:
`chunk_r{row}[_l{row-level}]_c{col}_h{buckets}[_hl{levels}]_rg{buckets}[_rgl{levels}]_v{version}.parquet`.
Level components containing only zeroes are omitted, so legacy names still
parse as an unrefined coordinate.

---

## Three-layer pruning

Queries pass through three pruning stages, from coarsest to finest. The
effectiveness of each layer depends on data distribution, filter selectivity,
and chunking configuration.

### Layer 1: chunk-level pruning (no I/O)

The catalog holds all chunk coordinates. The pruner eliminates coordinates
that cannot match:

- **Hash pruning**: filter `sensor_id = X` -> compute the bucket at each
  candidate's local level, discard non-matching chunks.
- **Range pruning**: filter `timestamp BETWEEN a AND b` -> test overlap at
  each candidate's local level, discard the rest. One-sided filters keep the
  open end at the limit of the integer domain. Insert-time statistics can
  become stale after updates.
- **Column-group pruning**: only read groups that contain requested columns.
- **Version resolution**: keep only the latest version per coordinate, (for that transaction).

### Layer 2: row-group pruning (Parquet statistics)

Each Parquet file has per-column min/max statistics per row group. Row groups
whose statistics prove no row can match (e.g., `max < filter_value` for a
`>=` filter) are skipped without reading data. In a cell with pending
corrections, a row group is also read if it may hold a corrected row whose new
values satisfy the filter.

### Layer 3: row-level filtering (Arrow SIMD)

Arrow evaluates the Boolean expression tree on the surviving rows. Disjunctions
use null-aware masks, including when a row matches more than one branch.

---

## Row ID strategies

The row ID determines which row bucket a row lands in. Four strategies:

| Strategy | Builder method | How `__row_id` is computed |
|---|---|---|
| Snowflake (default) | `.with_snowflake_id()` | Atomic counter from catalog. Sequential, unique. |
| Single column (integer) | `.with_primary_key_as_row_id("ts")` | Signed integers use `i64_to_ordered_u64()`. Unsigned integers keep their value. All four widths from 8 to 64 bits are supported. |
| Single column (string) | `.with_primary_key_as_row_id("uuid")` | `xxh3_64(string)` -- deterministic hash. |
| Composite hash | `.with_composite_key_as_row_id(vec!["a","b"])` | `xxh3_64(len(a) ++ a ++ len(b) ++ b)`. Length prefixes disambiguate fields. A 64-bit hash can still collide. |

Use a timestamp as the row ID only when each timestamp is unique across
the entire table. For simultaneous sensor measurements, use generated IDs
and a time range dimension, or supply an independent unique event key.
A direct insert with the same explicit ID in the same leaf replaces the
previous row. Buffered inserts require a new ID. Explicit Snowflake IDs
must be below `u64::MAX` so the next counter value is representable.

---

## Query API

```rust
// Full scan
db.select_all("events").execute().await?;

// Projection
db.select(&["value"]).from("events").execute().await?;

// Filters
db.select_all("events")
    .filter(Filter::eq("sensor_id", "s0"))
    .filter(Filter::between("timestamp", 0, 3600))
    .execute().await?;

// OR conditions
db.select_all("events")
    .filter(
        Filter::eq("sensor_id", "s0").or(Filter::eq("sensor_id", "s1"))
    )
    .execute().await?;

// Aggregations
db.select_all("events").count().await?;          // -> number of rows
db.select_all("events").sum("status").await?;    // integer columns
db.select_all("events").min("status").await?;    // -> Option
db.select_all("events").max("status").await?;    // -> Option
db.select_all("events").sum_f64("value").await?; // floating-point columns
db.select_all("events").min_f64("value").await?; // -> Option<f64>
db.select_all("events").max_f64("value").await?; // -> Option<f64>
db.select_all("events").avg("value").await?;     // both -> f64

// Limit
db.select_all("events").limit(100).execute().await?;
```

`limit(n)` applies before aggregation on the matching rows. Row order is
unspecified. `count` counts rows. Other aggregates skip null values. With no
valid inputs, sums and `avg` return zero and the extremes return `None`.

`sum`, `min` and `max` accept integer columns only and report out-of-range
results. The `_f64` variants accept floating-point columns. `sum_f64`
compensates rounding errors, and a NaN makes its result NaN.

### Filter constructors

| Constructor | Predicate |
|---|---|
| `Filter::eq(col, val)` | `col = val` |
| `Filter::neq(col, val)` | `col != val` |
| `Filter::gt(col, val)` | `col > val` |
| `Filter::gte(col, val)` | `col >= val` |
| `Filter::lt(col, val)` | `col < val` |
| `Filter::lte(col, val)` | `col <= val` |
| `Filter::between(col, lo, hi)` | `col >= lo AND col <= hi` (returns two filters) |

Filter values accept `i64`, `i32`, `u64`, `f64`, `f32`, `&str`, `String` and
`bool` via `Into<FilterValue>`.

On floating-point columns comparisons follow IEEE 754: a NaN in the data
satisfies only `neq`, and -0.0 equals 0.0. NaN as a filter value is an error, and
so is an integer that the column cannot represent exactly.

### Column projection optimization

The query engine attempts to minimize I/O by reading only the columns required:

| Query type | Columns actually read |
|---|---|
| `COUNT(*) WHERE x=y` | Row ID and filter columns |
| `SUM(col) WHERE x=y` | Row ID, target and filter columns |
| `SELECT a, b WHERE x=y` | Row ID, projection and filter columns |
| `SELECT *` | All columns |

On a 128-column table, `COUNT(*)` reads 1-2 columns instead of 128. The effectiveness depends on column group configuration.

---

## Architecture

### Write path

```
db.insert("events", &batch)
  -> generate __row_id (based on strategy)
  -> compute raw hash/range values
  -> route the row leaf through LevelMap
  -> descend its local hash/range DimensionMap
  -> group rows by full CellCoordinate + column group
  -> for each coordinate:
       if coordinate already exists in catalog:
         read existing parquet, concat, dedup by __row_id (merge-on-write)
       sort by range/hash/__row_id; write bounded row groups
       sync file and directory entry
  -> publish all coordinates and WAL retirement points in one synced sled batch
  -> for each overflow: measure every valid axis and split recursively
  -> replace manifest.json

db.insert_buffered / StreamInserter::write
  -> assign __row_id, fsync the batch to the WAL (hot buffer)
  -> visible to queries immediately; materialized through db.insert's path
     at flush (threshold / flush_hot_buffer / compact)

db.update_rows / db.delete_rows
  -> find each row in its cell or in the hot buffer
  -> fsync one record to the WAL (no Parquet is written)
  -> applied merge-on-read at query time; materialized by compaction/splits,
     or together with the buffered row at flush

db.compact / db.rebalance
  -> materialize patches, then coalesce underfilled local sibling leaves
```

### Read path

```
db.select(...).filter(...).execute()
  -> build extended projection (user columns + filter columns)
  -> prune_snapshot
       use the captured coordinates and versions (never waits for a writer)
       eliminate by hash, range, column group, version
  -> group surviving chunks by RowKey (row + every bucket/local level)
  -> parallel scan with Rayon
       for each RowKey
         use a full cache entry only at the identical snapshot
         read parquet files (one per required column group)
         if multiple groups: vertical_join on __row_id
         apply pending patches up to the query snapshot (merge-on-read)
         apply row-level filters
  -> append filtered hot rows from the same snapshot
  -> apply final projection (remove filter-only columns)
  -> return Vec<RecordBatch>
```

### Vertical join

When a query spans multiple column groups, batches are joined on `__row_id`:

1. Compute intersection of row IDs across all groups (inner join).
2. Filter each batch to keep only common rows.
3. Build `HashMap<row_id, index>` for O(1) reordering.
4. Reorder non-reference batches to match reference order.
5. Merge columns into a single RecordBatch.

### Parallelism

Rayon distributes the row cells and their column groups across its workers.
The async query API currently performs synchronous file reads on these workers.
Background compaction runs on a dedicated thread.

### Catalog

Backed by [sled](https://github.com/spacejam/sled) (embedded persistent KV store):

| Key | Value |
|---|---|
| `bincode(ChunkCoordinate)` | Latest version (u64) |
| `__next_txn_id__` | Monotonic transaction counter |
| `__next_row_id__` | Snowflake allocator |
| `__snowflake_reconciled_v1__` | One-time check of legacy Snowflake IDs completed |
| `__table_config__<name>` | Persisted TableConfig |
| `__range_v2__<length>:<table>:<col>` | Observed insert bounds for diagnostics |
| `__materialized__<patch key>` | Last transaction represented by durable files for this key |
| level map snapshot per table | Refined row cells |
| dimension map snapshot per table | Local hash/range internal nodes and split axes |

Each buffered insert, update or delete writes and syncs a single frame in
`wal/patches.wal`. On open, the engine replays complete frames and omits the
entries already materialized in the catalog. An incomplete final frame is
discarded. A checksum failure stops recovery before checkpointing.
The WAL is checkpointed on open, when no pending changes remain, and when it
has doubled since the last checkpoint (from 4 MiB).
An exclusive lock on `wal/patches.wal.lock` survives checkpoints. Drop all
clones of `db.patch_log()` before reopening. The lock file can remain on disk
after the operating system releases the lock.

---

## Project structure

```
src/
  api/database.rs          ChunkDb (main handle): tables, mutations, GC, queries
  config/table_config.rs   TableConfig, TableBuilder, RowIdStrategy
  catalog/
    version_catalog.rs     Sled-backed version tracking, row ID allocation,
                           topology snapshots, atomic split/merge commits
    hash_registry.rs       Level-aware xxh3 hash bucketing
    range_stats.rs         Global min/max statistics per range dimension
  storage/
    manifest.rs            manifest.json: the current files, for other programs
    format.rs              FORMAT: version of the on-disk layout
    chunk_coord.rs         CellCoordinate, adaptive ChunkCoordinate, ChunkInfo
    chunk_naming.rs        Filename format/parse, chunk_path()
    parquet_writer.rs      Sort, bounded row groups, encoding by size, SNAPPY
    chunk_cache.rs         Bounded in-memory cache of merged chunks
  partitioning/
    row_index.rs           bucket_at_level(), cell_row_range(), split math
    level_map.rs           Adaptive row grid: refined cells + routing guard
    dimension_map.rs       Persistent local hash/range refinement tree
    range_dim.rs           Level-aware range buckets and overlap
    column_groups.rs       ColumnGroupMapper
  concurrency/
    compaction_lock.rs     Per-cell mutual exclusion (splits vs compaction)
  write/
    batch_insert.rs        Routing, merge-on-write, split chooser, local
                           split/merge, hot buffer materialization
    stream_insert.rs       StreamInserter over the hot buffer
    patch_log.rs           PatchLog: update/delete/insert journal
    patch_wal.rs           WAL backing the PatchLog (fsync, replay, checkpoint)
    patch_apply.rs         Merge-on-read patch application + projection
    compaction.rs          Compactor: base + patches -> clean new version
    auto_compaction.rs     Background compaction thread
    crash_tests.rs         Process interruption and recovery tests
  query/
    filter.rs              Filter, FilterOp, FilterValue, CompositeFilter (OR)
    pruning.rs             Level-aware candidate selection on pinned coordinates
    aggregate.rs           Null-aware integer and floating-point aggregates
    query_builder.rs       Fluent API (select/filter/count/sum/...)
    direct_executor.rs     Query execution, patches, hot-buffer union, filters
    chunk_merger.rs        RowKey grouping and vertical join
```

---

## Dependencies

| Crate | Purpose |
|---|---|
| arrow 53, parquet 53 | Columnar format, compute kernels, Parquet I/O |
| thiserror | Error type derivation |
| futures | Async queries, without a runtime |
| rayon | Data parallelism |
| sled | Embedded persistent catalog |
| xxhash-rust (xxh3) | Hash bucketing and row ID hashing |
| bincode, serde, serde_json, serde_yaml | Catalog, manifest and table configuration |

---

## Tests and examples

```bash
cargo test --all-targets                        # library, contracts, examples
cargo run --example sensor_archive              # the program of this page
cargo run --example playground --release        # interactive demo
cargo run --example query_benchmark --release   # simple query benchmark

# ChunkDB vs DuckDB comparison (8 query patterns)
cargo run --release --features duckdb-benchmark --example chunkdb_vs_duckdb_benchmark -- \
  -r 2000000 -c 50 -s 200 --hash-buckets 20 --chunk-rows 50000 \
  --column-groups -b 10 -w 3
```

See [`examples/README.md`](examples/README.md) for the full list of examples and API reference.

### Compared with DuckDB

Medians on 2026-12-28, on one Mac laptop: two threads, data already in memory,
DuckDB 2.0.1 without a primary key, both syncing every commit to the disk. The
input is a [recording of 17 industrial sensors](https://doi.org/10.24432/C5CW21)
repeated to 25.2 million rows.

| | ChunkDB | DuckDB |
|---|---:|---:|
| Size on disk | **53 MiB** | 144 MiB |
| Append 73 measurements | **5.0 ms** | 6.9 ms |
| Correct one stored measurement | 7.0 ms | **4.0 ms** |
| 10 seconds of all sensors | 0.8–1.0 ms | **0.6 ms** |
| 1 hour of one sensor | 38–40 ms | **6.1 ms** |
| Sum of everything | 154–174 ms | **6.0–6.5 ms** |
| Import | 15–16 s | **3.3 s** |

With one million rows, recording and correcting while 40 queries per second
run, 95% of the queries end within 13–19 ms (DuckDB 12–16). A correction takes
10–13 ms (DuckDB 12–14).

DuckDB reads faster, above all long periods. ChunkDB takes less space on this
data, keeps up with a recording, and leaves the files open to other programs
while it writes: another process cannot open a DuckDB file that is being
written. These sensors have few distinct values, and other data can compress
less.

[`examples/archive_scale.rs`](examples/archive_scale.rs) and
[`benchmarks/comparison/scale.py`](benchmarks/comparison/scale.py) measure the
table. The [release notes](docs/release-0.6-robustness.md#misure) compare with the
previous version. Older reports describe the engine of their date:
[comparison with four databases](docs/confronto-htap-2026-12-23.md),
[layouts](docs/decisive-tests-and-verdict.md),
[recovery](docs/review-generale-2026-12-21/correzioni.md).

### Benchmarks

The `benchmarks/` directory contains automated runners with plotting and analysis:

```bash
cd benchmarks
./run_parametric.sh quick    # parametric sweep (~10 min)
./run_scaling.sh quick       # column scaling analysis (~20 min)
```

See [`benchmarks/README.md`](benchmarks/README.md) for full documentation, parameter reference, and results.

### Test coverage

Run `cargo test --locked --offline --all-targets` for the library, integration
tests and examples. The [recovery tests](tests/recovery_contract.rs) cover
legacy IDs, WAL ownership, missing files, integer keys and split order. The
[external reader tests](tests/external_files.rs) check the manifest. The
[public contract tests](tests/engine_contract.rs) compare rows and aggregates
against input-derived expectations through cache use, compaction and reopen.

| Area | Covers |
|---|---|
| Library tests | Row/hash/range refinement math, topology snapshots, legacy migration, filenames, patch WAL/application, cache and range stats |
| Query/write integration | Multi-batch insert, pruning, all filter ops, aggregations, projections, OR, limit, column groups + vertical join, negative timestamps |
| Mutations & concurrency | Snapshot-safe cache, updates/deletes, partition-key rejection, WAL replay, concurrent insert/compaction and GC |
| Adaptive grid | Row/hash/range split, exact level-aware pruning, reopen, column groups, sibling merge, physical sort/row groups and concurrent routing |

---


## Configuration tuning

> **Note (2026-08):** `.max_cell_rows(n)` enables adaptive split on row, hash
> and range axes. Start with a deliberately coarse base grid: the engine can
> refine an oversized cell, but it cannot yet pack unrelated underfilled base
> cells together. The empirical rules below describe fixed-grid behavior and
> should not be used as adaptive defaults.

Performance appears to be sensitive to chunking parameters. Since dimensions
interact (the actual chunk content is the intersection of all dimension
predicates), choosing parameters requires reasoning about the **combined**
effect, not each dimension in isolation. The following guidelines are based
on preliminary observations and may not generalize to all workloads.

### chunk_rows

```rust
.chunk_rows(N)  // Rows per row bucket
```

**Trade-off**: Large chunks → fewer files, slower range queries. Small chunks → more files, file opening overhead.

**Historical fixed-grid rule**:
```
chunk_rows × num_hash_buckets ≈ total_rows / 10-50
```

Examples:
- 100k rows, 10 sensors: `chunk_rows = 10000` → 10 row buckets × 10 hash = 100 files ✓
- 100k rows, 100 sensors: `chunk_rows = 50000` → 2 row buckets × 100 hash = 200 files ✓
- 100k rows, 100 sensors: `chunk_rows = 1000` → 100 row buckets × 100 hash = **10,000 files** ✗ (overhead!)

File opening has ~0.1-0.5ms overhead. With 1000+ files, queries spend more time opening files than reading data.

**Starting points** (to be validated per workload):
- Small datasets (<1M rows): `chunk_rows = 50,000`
- Medium (1-10M): `chunk_rows = 100,000`
- Large (>10M): `chunk_rows = 250,000+`

### num_hash_buckets

```rust
.add_hash_dimension("sensor_id", N)
```

**Trade-off**: More buckets → better pruning granularity, more files. Fewer buckets → wider scans, fewer files.

**Adaptive starting point**: use a small base fanout (often 2-8), then let
local extendible-hash splits increase resolution only in overflowing cells.
Matching bucket count to cardinality is appropriate only when dedicated small
files are intentional.

**File count impact**: Each hash bucket creates a separate file per (row_bucket, col_group, range_bucket). With 100 hash buckets, 10 row buckets, 3 column groups = 3,000 files.

### range_dimension vs row_bucket

The following applies only to a table with a globally unique integer timestamp.
- Signed timestamp keys use `row_bucket = i64_to_ordered_u64(timestamp) / chunk_rows`
- **range_dimension** on timestamp creates ADDITIONAL partitioning

**Design decision**:
- **Skip range_dimension for timestamp if timestamp = row_id** (avoids file explosion)
- **Use range_dimension** when you need finer temporal granularity than chunk_rows provides

Example:
```rust
// GOOD: timestamp-based row buckets only
.with_primary_key_as_row_id("timestamp")
.chunk_rows(3600)  // 1-hour buckets

// BAD: redundant dimensions
.with_primary_key_as_row_id("timestamp")
.chunk_rows(3600)
.add_range_dimension("timestamp", 3600)  // Same bucketing twice!

// GOOD: different granularity
.with_primary_key_as_row_id("id")  // Sequential ID
.add_range_dimension("timestamp", 3600)  // Hour-based pruning
```

The engine can prune row buckets directly for a single signed integer key. A time range dimension is useful when timestamps repeat and the row ID is generated independently.

### Column groups

```rust
.add_column_group(vec!["id", "timestamp", "sensor_id"])
.add_column_group(vec!["value1", "value2", ...])
```
to store separately blocks of columns.



---

## Known issues and limitations

### Open issues

1. **Underfilled base cells** — row/hash/range splits now handle overflow, and
   local siblings can merge back, but unrelated level-zero cells cannot be
   packed together. A base grid that starts too fine still creates many small
   files, especially with UUID and skewed dimensions.
2. **Manual GC.** Long-lived readers pin old Parquet versions. Run
   `collect_garbage` after dropping them to release those files.
3. **Catalog enumeration.** Pruning starts from every live coordinate in
   the table. A snapshot also copies references to its pending batches.
4. **Serialized writers.** Inserts, buffered writes, updates, deletes,
   compaction, rebalancing and GC share one writer lock per table. A writer
   waits while the buffer is written to Parquet.
5. **Recovery coverage.** Tests cover abrupt process exits and truncated WAL
   writes on local storage. Power loss, network filesystems and failed hardware
   remain unverified.
6. **Aging dependencies.** `bincode` 1 and `serde_yaml` are no longer
   maintained, and `sled` announces a format change. Replacing them changes the
   on-disk format, which the `FORMAT` file now allows. See the
   [plan](docs/release-0.6-robustness.md#next).

### Limitations

- **Experimental status**: APIs and storage formats may change. The `FORMAT`
  file makes an older library refuse newer databases. Conversions between
  formats will be written when a format changes.
- **Updates/deletes are patch-based**: `update_rows`/`delete_rows` journal patches applied merge-on-read; heavy un-compacted patch volume slows reads until compaction. Updates must carry the full table schema.
- **Dimension interaction**: Chunk size is the intersection of every axis.
  Adaptive refinement prevents oversized leaves; it cannot yet combine sparse
  base intersections into one physical segment.
- **Partition-key updates do not relocate**: an update that would change its
  hash/range cell is rejected explicitly; perform delete + insert instead.
- **OR conditions.** Only predicates mandatory in all branches contribute to pruning. A disjunction can still require a broad scan.
- **String filters**: Only `Eq` and `NotEq` have row-level implementations. Other operators return errors.
- **No distributed mode**: Single-node only. Catalog is local sled DB.
- **Snapshot lifetime.** `create_executor` captures the table's Parquet versions,
  buffered rows and patches. Retain the executor to repeat a read. Each
  query builder captures a new view on execution. Historical snapshots cannot
  be reopened after the executor is dropped or the process exits.
- **Batch-in-memory reads**: Queries materialize all matching chunks into `Vec<RecordBatch>` in memory before returning. For large result sets this can cause high memory usage. A streaming approach (returning an async `RecordBatchStream` that yields batches lazily as chunks are read) is planned but not yet implemented.
- **Query API surface**: The current filter API (`Filter::eq`, `Filter::between`, `.or()`) covers common cases but remains low-level and verbose for complex predicates. A future goal is to simplify the API (e.g., more ergonomic compound filters, builder-style predicates) and extend operator coverage (e.g., `IN`, `LIKE`, range operators on strings). This is not urgent but would improve usability.


## Status and roadmap

The current design reference is [docs/design.md](docs/design.md): logical
regions mapped to packed segments, dense/sparse encodings, recent deltas and
consistent versioned read views. The current engine pins per-table views.
Packed segments and distinct dense/sparse encodings remain proposals. [docs/architecture-evolution.md](docs/architecture-evolution.md)
records the earlier adaptive-grid plan. Progress against that historical plan:

| Phase | Content | Status |
|---|---|---|
| 1 | WAL-backed PatchLog (durable updates/deletes) | ✅ release 0.3 — [docs/release-0.3-patch-wal.md](docs/release-0.3-patch-wal.md) |
| 1 | Queryable hot buffer + insert-side WAL, orphan GC | ✅ release 0.4 — [docs/release-0.4-hot-buffer-gc.md](docs/release-0.4-hot-buffer-gc.md) |
| 2 | Adaptive row grid (`level` in coordinates, split-on-overflow, compact-on-split) | ✅ release 0.2 — [docs/release-0.2-adaptive-row-grid.md](docs/release-0.2-adaptive-row-grid.md) |
| 3 | Local hash/range splits, sibling merge, in-file sort, bounded row groups and Bloom writes | ✅ release 0.5 — [docs/release-0.5-adaptive-multidimensional-grid.md](docs/release-0.5-adaptive-multidimensional-grid.md) |
| — | Robustness: buffered corrections, reads that do not wait, manifest, floats, format marker | ✅ release 0.6 — [docs/release-0.6-robustness.md](docs/release-0.6-robustness.md) |
| Next | A trial with real measurements | before further work on the engine |
| Later | Packed segments and immutable deltas ([design](docs/design.md)) | proposal |

The 0.2 code review and its gap analysis live in
[docs/review-0.2-code-review.md](docs/review-0.2-code-review.md).

Operational backlog: power-loss testing, archives larger than memory, runs of
several days, streaming reads (`RecordBatchStream`), scheduled GC, group commit
for the WAL and broader filter/operator coverage.
