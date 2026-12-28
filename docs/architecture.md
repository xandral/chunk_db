# Architecture

How ChunkDB stores measurements, what every call does on disk and what it
guarantees. This page describes release 0.6 and needs no knowledge of the
source: the [source map](#source-map) at the end tells where each part lives.
To use the library, start from the [README](../README.md).

**The model:** [The idea](#the-idea) ·
[From a row to a file](#from-a-row-to-a-file) ·
[Row identifiers](#row-identifiers) · [On disk](#on-disk)

**How it works:** [Writing](#writing) ·
[Publication and crashes](#publication-and-crashes) · [Reading](#reading) ·
[Uneven data](#uneven-data-the-adaptive-grid) ·
[Files for other programs](#files-for-other-programs) ·
[Opening a database](#opening-a-database) · [Concurrency](#concurrency) ·
[Inside a Parquet file](#inside-a-parquet-file)

**Using it well:** [Choosing the grid](#choosing-the-grid) ·
[Why it is like this](#why-it-is-like-this) · [Limits](#limits) ·
[What could come next](#what-could-come-next) · [Source map](#source-map)

---

## The idea

Measurements are usually read by time and by sensor: *the pump, this morning
from ten past nine to half past*. ChunkDB cuts a table along those two
directions into a grid and stores every cell in its own Parquet file. The cell
of a row follows from its values with a formula. A query applies the same
formula to its conditions and opens only the cells that can hold the answer.

```text
                 sensors   group 0   group 1   group 2   group 3
time   08:00 – 09:00        file      file      file      file
       09:00 – 10:00        file     [FILE]     file      file     ← the pump, 09:10 – 09:30
       10:00 – 11:00        file      file      file      file
```

The model is [Zarr](https://zarr.dev/), which stores large arrays of numbers as
grids of chunks. A table is harder than an array, because its cells are not
equally full. Three facts explain most of what follows:

- **Files never change.** A change writes a new version of a file, under a new
  name.
- **Rewriting a file for every measurement would be slow.** Small writes go to a
  log and stay in memory until there are enough of them.
- **The files are for everyone.** They are plain Parquet, and a list tells other
  programs which ones are current.

## From a row to a file

Four coordinates give the file of a row:

| Coordinate | Computed from | Formula | What it is for |
|---|---|---|---|
| Row bucket | the row identifier | `id / chunk_rows` | limits the rows in a file, finds rows by identifier |
| Time window, or another *range* | an `Int64` or `Timestamp` column | `floor(value / size)` | reading a period |
| Group, by *hash* | a text, integer or Boolean column | `xxh3(value) % groups` | reading some sensors |
| Column group | the name of the column | set by the table | wide tables |

Take the table of the [quickstart](../README.md#quickstart): one-hour windows,
four groups of sensors, a million rows per row bucket. Row 5 is a reading of
the pump at 01:30, or 5,400,000 milliseconds:

```text
row bucket    5 / 1,000,000                     = 0
sensors       xxh3("pump") % 4                  = 1
time          floor(5,400,000 / 3,600,000)      = 1
columns       a single group                    = 0

chunk_r0_c0_h1_rg9223372036854775809_v4.parquet
```

- The long number is the time window. Windows before 1970 are negative, so 2^63
  is added to keep all of them in order.
- `v4` is the version: the number of the transaction that wrote the file.
- The full pattern is
  `chunk_r{row}[_l{level}]_c{columns}_h{groups}[_hl{levels}]_rg{windows}[_rgl{levels}]_v{version}.parquet`.
  Levels appear only in cells that [have been split](#uneven-data-the-adaptive-grid).
  A table without groups or windows has no `h` or `rg` part.

**Units.** The size of a window is in the unit of its column. The exception is
`Timestamp`, whose values are microseconds and whose windows are in seconds.

**Column groups.** A table with very many columns can also be cut vertically: each
group of columns gets its own files. All of them contain the row identifier,
which joins the groups again. Columns that no group mentions form one more
group. Parquet already lets a query read single columns, so without a specific
reason leave the table in one piece.

A table can have several ranges and hashes. Each one multiplies the number of
cells, and so of files.

## Row identifiers

Every row has a `__row_id`, an unsigned 64-bit integer stored in every file.
Corrections and deletions name rows with it.

| Identifier | How it is made | When to use it |
|---|---|---|
| Generated (default) | the next number of a counter | sensors can measure at the same instant |
| `with_primary_key_as_row_id`, integer column | the value itself, in the same order | the column is unique in the whole table |
| `with_primary_key_as_row_id`, text column, or `with_composite_key_as_row_id` | a 64-bit hash | the records have a key of their own |

Columns declared with `add_primary_key` become the identifier in the same way.

- **A timestamp is an identifier only if no two rows share it.** Otherwise the
  second row replaces the first.
- **With a hash, set `chunk_rows(u64::MAX)`.** Hashes are spread over all the
  64-bit numbers. With the default, or with any value in the millions, almost
  every row gets a file of its own. With this setting only time windows and
  groups decide the size of the files.
- With a signed integer as identifier, queries on that column skip files through
  the row bucket. A range on the same column would only add files.
- Two different keys could have the same hash and be taken for the same row. The
  probability that it happens is about 1 in 60,000 with 25 million rows, and 3%
  with a billion.

## On disk

```text
db/
├── FORMAT                      version of this layout
├── catalog/versions/           which files are current, and the table definitions
├── wal/
│   ├── patches.wal             the log: recent rows, corrections, deletions
│   └── patches.wal.lock        held by the process that has the database open
└── measurements/               one directory per table
    ├── manifest.json           the current files, for other programs
    └── chunks/
        └── chunk_r0_c0_h1_rg9223372036854775808_v4.parquet
```

The catalog is a [sled](https://github.com/spacejam/sled) key-value store. It
holds the current version of every cell, the table definitions, the counters
for transactions and identifiers, the splits, and up to which transaction the
files already contain the log.

---

## Writing

```text
insert_buffered, StreamInserter ─┐
update_rows, delete_rows ────────┴─► log, synced ─► memory ─► visible to queries
                                                      │
                                                      │  flush_hot_buffer, compact
                                                      ▼
insert ───────────────────────────────────► new Parquet files, synced
                                                      ▼
                                              catalog, synced ─► visible to queries
                                                      ▼
                                              manifest.json, for other programs
```

**Small writes: the log.** `insert_buffered` gives every row its identifier,
appends one record to the log, syncs it to the disk and then makes the rows
visible. No Parquet file is written. One call is one record with a checksum,
so after a crash it is found whole or not at all. The rows stay in memory
until something writes them to Parquet: `flush_hot_buffer`, `compact` or the
row threshold of a `StreamInserter`. A buffered row must have a new identifier.

**Large writes: the files.** `insert` and the flush of the buffer do the same
work:

1. compute the cell of every row;
2. for each cell that receives rows, read its current file, add the rows, sort
   them and write a new version;
3. make all the new files current with one catalog transaction;
4. split the cells that have become [too large](#uneven-data-the-adaptive-grid),
   if the table allows it.

In `insert`, a row with an existing identifier replaces the old one. Writing a
few rows this way costs the rewriting of whole files, which is why there is a
buffer.

**Corrections and deletions.** `update_rows` takes complete rows and
`delete_rows` takes identifiers. Both append one record to the log, also for
rows that are still in the buffer. The files stay as they are: queries apply
the change while they read, and compaction writes it later. An unknown
identifier is an error. So is a correction that would move the row to another
cell, such as another sensor or time window: delete the row and insert it again.

**Compaction.** `compact` rewrites the files that contain changed rows, writes
the buffer, and joins again split cells that have become small.
`start_auto_compaction` does it on a thread of its own. By default it looks
every 30 seconds and acts when 500 changes are waiting in the table, or 50 in
the buffer or in one row bucket. A change is one call, however many rows it has.

**The size of the log.** All tables share one log. It is emptied when nothing is
waiting, and otherwise rewritten without its dead records when it has doubled,
starting from 4 MiB.

## Publication and crashes

A write to the files has one decisive instant: the catalog transaction. Before
it the old files are current, after it the new ones. Everything the
transaction mentions has already been synced, file names included.

| If the program stops | the next `open` finds |
|---|---|
| while it appends to the log | an incomplete record, and discards it. The call had not returned |
| after the log is synced | the change, even if the call had not returned |
| while it writes Parquet files | the previous files, still current. The new ones are leftovers for the garbage collection |
| after the catalog transaction | the new files. It skips what they already contain in the log |
| before `manifest.json` is replaced | an old list, and rewrites it |

The tests stop a process at each of these points during inserts, corrections,
deletions, flushes and compactions, reopen the database and compare all the rows.

A call is the unit of change: all of its rows become visible together, in one
table. There are no transactions over several calls or tables.

## Reading

A query first takes a **view**: the list of the current files and the changes
that are waiting in memory, copied together in one step. It sees every write
that had returned and never waits for one in progress. Later writes do not
alter it, and its files are not deleted while it is in use. Each query takes
its own view. `create_executor` keeps one for several queries.

Then it discards as much as possible, from coarse to fine:

1. **Files.** The coordinates in the view exclude cells without opening them.
2. **Row groups.** A Parquet file is divided into groups of at most 8,192 rows,
   each with the minimum and maximum of its columns. Groups that cannot match are
   not read.
3. **Rows.** What is left is read, only in the columns needed, corrected with the
   pending changes and filtered.

Finally it adds the matching rows of the buffer. Cells are read in parallel.

| Condition | Skips files | Skips row groups |
|---|---|---|
| `=` on a hash column | yes | `Int64` and text |
| `=`, `<`, `>`, `between` on a range column | yes | yes |
| the same on a signed integer used as identifier | yes | `Int64` |
| the same on other `Int64`, `Timestamp` and floating-point columns, `=` on text | no | yes, if near rows have near values |
| `!=` | no | no |
| `a OR b` | no | no: only conditions outside the `OR` help |

**Pending corrections** do not hide rows. A row group is also read if it may hold
a row whose corrected values match, whatever its statistics say.

**Memory.** The list of files, the buffer and the pending changes stay in memory,
and so does the whole result of a query. A cache of at most 64 MiB keeps
corrected cells and the identifiers of the cells being written.

## Uneven data: the adaptive grid

The grid is fixed by default. If some sensors record much more than others, some
cells become much larger. `max_cell_rows(n)` lets the engine split them: when a
write leaves a file with more than `n` rows, its cell is cut in two halves, and
again until they fit or cannot be cut further.

The halves follow the same formulas at double resolution, so rows are still
found by computing:

| Direction | Formula at level `L` |
|---|---|
| Row bucket | `floor(id · 2^L / chunk_rows)` |
| Range | `floor(value · 2^L / size)` |
| Hash | `xxh3(value) % (groups · 2^L)` |

The catalog only remembers which cells were cut, and in which direction. The
engine chooses the direction by counting the actual rows. It prefers a range or
hash cut when its larger half is within 10% of the best row cut, because that
rewrites one cell. A row cut rewrites every cell of the row bucket.

`compact` and `rebalance` join two halves again when one is empty, or when both
have at most `n / 4` rows. Row cuts are permanent. Cells that were small from the
beginning are never joined, so a grid that is [too fine](#choosing-the-grid)
stays too fine.

## Files for other programs

The `chunks` directory alone is not enough to read a table. It also holds
replaced versions and leftovers, and reading everything would return some rows
twice. `manifest.json` lists the current files:

```json
{
  "format": 1,
  "table": "measurements",
  "version": 4,
  "column_groups": [["time", "sensor", "value"]],
  "files": [
    {"path": "chunks/chunk_r0_c0_h1_rg9223372036854775808_v4.parquet", "column_group": 0},
    {"path": "chunks/chunk_r0_c0_h3_rg9223372036854775808_v4.parquet", "column_group": 0}
  ]
}
```

- The file is replaced in one step after every publication, so a reader finds a
  complete list. The [README](../README.md#read-the-files-with-other-programs)
  shows how to use it from DuckDB and pandas.
- It covers the files only. Rows in the buffer and pending corrections enter it
  with `compact`.
- With several column groups, read each group and join them on `__row_id`.

**Garbage collection.** `collect_garbage(table, min_age)` deletes the files that
are neither current nor used by a view of this process. Other programs are
protected by `min_age`, which must exceed their longest read: the age of a file
starts when it leaves the manifest. Nothing is deleted until this is called.

## Opening a database

`ChunkDb::open` does this, in order:

1. checks `FORMAT`. A database written by a newer library is refused;
2. opens the catalog and loads the tables. If the database is open elsewhere, or
   has just been closed, the catalog is locked: it waits for five seconds at most.
   If `FORMAT` is there and the catalog is not, the copy is incomplete and is
   refused. The same holds for the log;
3. checks that no two tables share a directory;
4. reads the log and skips what the files already contain. A damaged record stops
   the opening and leaves the log untouched for diagnosis;
5. checks the counter of generated identifiers;
6. rewrites the log without dead records, and the manifests if they are outdated.

A database without `FORMAT` comes from release 0.5 or earlier. It is opened, its
generated identifiers are checked once for duplicates, and it is marked with
format 1.

## Concurrency

One process at a time opens a database. Others can read its files through the
manifest. Within the process, threads share a `ChunkDb`:

| | waits for writes to the same table | waits for writes to other tables |
|---|---|---|
| A query | no | no |
| A write | yes, one at a time | briefly, for the shared log and catalog |

Compaction and garbage collection count as writes. While the buffer is being
written to Parquet, new measurements for that table wait.

Queries are futures without a runtime. They do their work on the threads of
[Rayon](https://github.com/rayon-rs/rayon), and the thread that polls them waits
until it is done. In an async server run them where blocking is allowed, for
example with Tokio's `spawn_blocking`.

*For contributors.* The boundary between readers and writers is the
`chunk_index` lock of the catalog. A publication swaps files and retires the
changes they contain under one write guard, and a view copies both under one
read guard. No disk access happens under it, except when a table is loaded for
the first time. Locks are taken in this order: table write lock, compaction
lock, transaction counter, log, `chunk_index`, pending changes, pins and cache.

## Inside a Parquet file

- **Order.** Rows are sorted by the range columns, then by the hash columns, then
  by identifier. In the usual table: by time, then by sensor.
- **Row groups.** At most 8,192 rows, so that the statistics exclude more.
- **Encoding.** For every numeric column the writer estimates the size of each
  encoding on a sample and takes the smallest: a dictionary for values that
  repeat, differences for integers that grow regularly, plain values otherwise.
- **Compression.** Snappy.
- **Bloom filters.** Written for the hash columns, for the programs that use them.
  ChunkDB does not read them.

---

## Choosing the grid

A file costs an opening, its metadata and a worse compression, so it should hold
at least tens of thousands of rows. Estimate them before creating the table,
because the grid cannot be changed later:

```text
rows per file ≈ rows in a time window / groups of sensors

100 sensors, one reading per second, windows of one hour, 4 groups:
360,000 / 4 = 90,000 rows per file
```

| Setting | Start from | If too small | If too large |
|---|---|---|---|
| Time window | the period you usually read, or more | many files | queries open larger files than they need |
| Groups of sensors | 2–8 | the file of a sensor holds many others | many files |
| `chunk_rows` | 1,000,000, or `u64::MAX` with [hashed identifiers](#row-identifiers) | many files | later writes to the same cells rewrite larger files |
| `max_cell_rows` | not set. About 100,000 if a few sensors record most rows | many files | cells are never split |

## Why it is like this

The choices below were tested in December 2026 against their alternatives. The
[original reports](https://github.com/xandral/chunk_db/tree/1c1e85ae7893536c99c7932083d75f471d9b529a/docs)
(in Italian) have the methods and the data.

| Choice | Alternative | What the tests showed |
|---|---|---|
| Plain Parquet | a binary grid of our own | It read one second of one sensor in 0.01 ms, against 0.6 of DuckDB. It took 37 MiB instead of 9–11, and no other program could read it |
| One layout for all cells | dense arrays in full cells, B-trees in sparse ones | In memory, choosing between the two saved 45% over arrays everywhere. A single compact layout, a bitmap and the values present, saved 49% |
| Fixed grid by default | splitting full cells | With uneven sensors, reading 1% of the time went from 9.3 to 3.4 ms and loading from 1.5 to 7.7 s. With random identifiers no cell was ever split |
| Corrections stay in the log | writing the buffer to files before each correction | That writing took 88% of the time of a correction |
| Not a general database | competing on totals and SQL | DuckDB sums 25 million rows in 6 ms, ChunkDB in more than 150 |

## Limits

- **Fixed tables.** Columns and grid cannot change after the table is created. A
  grid that is too fine leaves many small files, and the remedy is a new table.
- **Long periods.** Reading a lot of data is slower than in DuckDB: about six times
  for one hour of one sensor among 25 million rows. The
  [benchmarks](../benchmarks/README.md) have the figures.
- **One writer.** Writes to the same table take turns, in a single process.
- **Memory.** Results are built in memory, not streamed.
- **Queries.** Text and Boolean columns support `=` and `!=` only, and `Date32`
  columns have no filters. There are no joins, grouping or sorting: other
  programs can do that on the files.
- **Not tested.** Power loss, failing disks, network drives, Windows, archives
  larger than memory, runs of several days.
- **Aging dependencies.** `bincode` 1 and `serde_yaml` are no longer maintained,
  and `sled` announces a new file format.

## What could come next

A trial with real measurements comes first: it tells which of these matter.

1. **Replace the aging dependencies**, together, with a format 2 that converts
   existing databases. Release 0.6 already refuses databases with a newer format.
2. **Accept writes while the buffer is being written to Parquet.**
3. **Return results as a stream** instead of holding them in memory.
4. **Put several cells in one file.** This would remove the problem of small files,
   and is the largest change. A
   [design proposal](https://github.com/xandral/chunk_db/blob/1c1e85ae7893536c99c7932083d75f471d9b529a/docs/design.md)
   (in Italian) describes it, with versioned manifests and separate layouts for
   dense and sparse cells.

## Source map

| Path | Content |
|---|---|
| [`src/api/database.rs`](../src/api/database.rs) | `ChunkDb` and `TableBuilder`: opening, tables, garbage collection |
| [`src/config/table_config.rs`](../src/config/table_config.rs) | table definitions and their validation |
| [`src/write/batch_insert.rs`](../src/write/batch_insert.rs) | inserts, corrections, buffer, splits and merges |
| [`src/write/patch_log.rs`](../src/write/patch_log.rs), [`patch_wal.rs`](../src/write/patch_wal.rs) | pending changes in memory and their log on disk |
| [`src/write/patch_apply.rs`](../src/write/patch_apply.rs) | applying pending changes to rows |
| [`src/write/compaction.rs`](../src/write/compaction.rs), [`auto_compaction.rs`](../src/write/auto_compaction.rs) | compaction, also in the background |
| [`src/write/stream_insert.rs`](../src/write/stream_insert.rs) | `StreamInserter` |
| [`src/catalog/version_catalog.rs`](../src/catalog/version_catalog.rs) | current files, publication, views, counters |
| [`src/partitioning/`](../src/partitioning) | the formulas of the grid and the record of the splits |
| [`src/storage/`](../src/storage) | file names, Parquet writer, manifest, `FORMAT`, cache |
| [`src/query/query_builder.rs`](../src/query/query_builder.rs), [`filter.rs`](../src/query/filter.rs) | the query API |
| [`src/query/pruning.rs`](../src/query/pruning.rs), [`direct_executor.rs`](../src/query/direct_executor.rs) | choosing the files, reading them, filtering |

The tests in [`tests/`](../tests) and
[`src/write/crash_tests.rs`](../src/write/crash_tests.rs) compare the engine with
independent models of the data: `engine_contract` for the rows, `recovery_contract`
and `crash_tests` for reopening, `concurrent_reads` for views, `external_files` for
the manifest.
