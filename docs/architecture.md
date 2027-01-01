# Architecture

How ChunkDB works inside: where a measurement goes, how a query finds it again, and what
a crash leaves behind. You do not need this page to use the library. For that there is
the [guide](guide.md).

- **[Part 1: the whole picture](#part-1-the-whole-picture)** explains everything in a few
  minutes: [the idea](#the-idea), [the five parts](#the-five-parts),
  [the life of a measurement](#the-life-of-a-measurement),
  [how a query finds its rows](#how-a-query-finds-its-rows),
  [reading while writing](#reading-while-writing), [after a crash](#after-a-crash).
- **[Part 2: the details](#part-2-the-details)** is to look things up:
  [the file of a row](#the-file-of-a-row), [identifiers](#row-identifiers),
  [the folder](#the-folder), [writing](#writing),
  [cells that grow too much](#cells-that-grow-too-much),
  [the manifest](#the-manifest), [opening](#opening-a-database),
  [inside a Parquet file](#inside-a-parquet-file), [threads](#threads-and-locks).
- **[Part 3: the reasons](#part-3-the-reasons)** tells
  [why it is like this](#why-it-is-like-this),
  [what could come next](#what-could-come-next), and
  [where everything is in the source](#source-map).

---

## Part 1: the whole picture

### The idea

Measurements are usually read by time and by sensor: *the pump, this morning, from ten
past nine to half past*. ChunkDB divides a table along those two directions, like a grid,
and keeps each cell of the grid in a file of its own.

```text
                 sensors   group 0   group 1   group 2   group 3
time   08:00 – 09:00        file      file      file      file
       09:00 – 10:00        file     [FILE]     file      file     ← the pump, 09:10 – 09:30
       10:00 – 11:00        file      file      file      file
```

The cell of a row follows from its values with a formula. So a query applies the same
formula to its conditions, and opens only the cells that can contain the answer. There is
no index of the rows to keep up to date. The idea comes from [Zarr](https://zarr.dev/), which divides
large arrays of numbers in the same way.

### The five parts

```mermaid
flowchart LR
    small["New rows,<br/>corrections,<br/>deletions"] --> log[("Log")]
    log --> memory["Memory"]
    memory -->|compact, flush| parquet[("Parquet files")]
    large["Large imports"] --> parquet
    memory --> queries(["Your queries"])
    parquet -->|catalog| queries
    parquet -->|manifest| others(["DuckDB,<br/>pandas"])
```

| Part | What it is | Why it exists |
|---|---|---|
| **Log** | a file where every small change is added at the end | adding a line is fast, while rewriting a Parquet file for every measurement would be slow |
| **Memory** | the same changes, ready for the queries | a query sees them before they reach the files |
| **Parquet files** | the archive, one file for each cell. A file is never changed: each write makes a new version of it | who is reading the old version is not disturbed |
| **Catalog** | a small database that knows which version of each file is the current one | many files can be replaced in a single instant |
| **Manifest** | the list of the current files, as JSON | other programs need to know which files to read |

### The life of a measurement

1. **It is saved.** Your program calls `insert_buffered`. The row receives its number, is
   added to the log and reaches the disk. The call returns after a few milliseconds. From
   this moment queries see the row, and a crash cannot lose it.
2. **It moves to a file.** After some thousands of rows, or when you ask for it, ChunkDB
   finds the cell of each row. For each cell it reads the current file, adds the new rows,
   and writes a new version next to the old one. Then the catalog makes all the new
   versions current, in one instant.
3. **It is corrected.** `update_rows` adds the new value to the log. The file stays as it
   is: queries read it and put the new value in its place.
4. **The correction reaches the file.** `compact` writes a new version of the file with
   the right value. Now other programs see it too.
5. **The old versions go away.** `collect_garbage` deletes them, when enough time has
   passed that nobody is reading them.

### How a query finds its rows

A query discards what it does not need in three steps, from the largest to the smallest.
Here it asks for ten seconds of all the sensors, in an archive of 25 million rows:

| | What it checks | What remains |
|---|---|---|
| | the whole archive | 25,159,680 rows in 159 files |
| 1 | the cell of each file, without opening it | 3 files |
| 2 | the minimum and maximum of each block of a file | 4 blocks, 25,231 rows |
| 3 | each row | 7,280 rows, the answer |

The files are read in parallel. Then the query puts in the corrections that are waiting,
and adds the rows that have not reached a file yet. All of this takes about a millisecond.

The grid also has a weak side. One hour of a single sensor, in the same archive, reads 2.6
million rows to return 360,000, because the files of that sensor also hold seven others, in
order of time.

### Reading while writing

A query begins by taking a **view**: the list of the current files and the changes that
are waiting in memory, copied together in the same instant. Later writes do not alter it.
So a query never waits for a write, and sees each call whole or not at all. The files of a
view are not deleted while it is in use.

### After a crash

Every write has one decisive instant. For a small change it is when the log reaches the
disk, for the files it is when the catalog does. Before it nothing has happened, after it
everything has.

| If the program stops | the next `open` finds |
|---|---|
| while it writes to the log | an incomplete record, and discards it. The call had not returned |
| after the log has reached the disk | the change, even if the call had not returned |
| while it writes Parquet files | the previous files, still current. The new ones are leftovers, for `collect_garbage` |
| after the catalog has reached the disk | the new files. It skips what they already contain in the log |
| before the manifest is replaced | an old list, and writes it again |
| while it opens the database | the same data. It removes what the interrupted opening has left |

The tests stop a process at each of these points, and also at random moments. Then they open
the database again and compare every row.

---

## Part 2: the details

### The file of a row

Four numbers, the coordinates of the cell, give the file of a row:

| Coordinate | Computed from | Formula | What it is for |
|---|---|---|---|
| Row bucket | the row identifier | `id / chunk_rows` | limits the rows of a file, and finds a row by its identifier |
| Period, or another *range* | an `Int64` or `Timestamp` column | `floor(value / size)` | reading a period |
| Group, or *hash* | a text, integer or Boolean column | `xxh3(value) % groups` | reading some sensors |
| Column group | the name of the column | decided by the table | very wide tables |

For example, in the table of the [quickstart](../README.md#quickstart) the periods are of
one hour, the groups of sensors are four, and a row bucket has a million rows. Row 5 is a
value of the pump at 01:30, which is 5,400,000 milliseconds:

```text
row bucket    5 / 1,000,000                     = 0
group         xxh3("pump") % 4                  = 1
period        floor(5,400,000 / 3,600,000)      = 1
columns       a single group                    = 0

chunk_r0_c0_h1_rg9223372036854775809_v4.parquet
```

- The long number is the period. The periods before 1970 are negative, so 2^63 is added to
  keep all of them in order.
- `v4` is the version: the number of the write that made the file.
- The complete form is
  `chunk_r{row}[_l{level}]_c{columns}_h{groups}[_hl{levels}]_rg{periods}[_rgl{levels}]_v{version}.parquet`.
  The levels appear only in [cells that have been divided](#cells-that-grow-too-much). A
  table without groups or periods has no `h` or `rg`.
- The size of a period is in the unit of its column, except for `Timestamp`: its values are
  in microseconds and its periods in seconds.
- Each column group has its own files. All of them contain the row identifier, which joins
  them again. The columns that no group mentions form one more group.
- A table can have several ranges and hashes. Each one multiplies the number of files.

### Row identifiers

Every row has a `__row_id`, an unsigned 64-bit integer that is stored in the files.
Corrections and deletions use it to name the rows.

| Identifier | How it is made |
|---|---|
| Generated, the default | the next number of a counter |
| `with_primary_key_as_row_id` on an integer column | the value itself, in the same order |
| `with_primary_key_as_row_id` on a text, or `with_composite_key_as_row_id` | a 64-bit hash |

Columns declared with `add_primary_key` become the identifier in the same way.

- **A hash can be any 64-bit number.** With an ordinary `chunk_rows` nearly every row would
  fall in a bucket of its own, and so in a file of its own. So with hashes the default is a
  single bucket, and a new table cannot have a `chunk_rows` smaller than 2^48.
- Two different keys can have the same hash, and would be taken for the same row. The
  probability that it happens is about 1 in 60,000 with 25 million rows, and 3% with a
  billion.
- When the identifier is a signed integer column, queries on that column also use the row
  bucket to skip files. A range on the same column would only add files.

### The folder

```text
db/
├── FORMAT                      version of this layout
├── catalog/versions/           the catalog
├── wal/
│   ├── patches.wal             the log
│   └── patches.wal.lock        held by the program that has the database open
└── measurements/               one folder for each table
    ├── manifest.json           the current files, for other programs
    └── chunks/
        └── chunk_r0_c0_h1_rg9223372036854775808_v4.parquet
```

The catalog is a [sled](https://github.com/spacejam/sled) key-value store. It holds the
current version of every cell, the definitions of the tables, the counters of writes and
identifiers, the cells that have been divided, and up to which point the files already
contain the log.

### Writing

**A small write** is one record of the log, with a checksum. It is found whole after a
crash, or not at all. The rows then wait in memory until `flush_hot_buffer`, `compact` or
the threshold of a `StreamInserter` writes them to Parquet.

**Corrections and deletions** are also one record of the log, even for rows that have not
reached the files. A correction must leave the row in its cell.

**A write to the files**, whether an `insert`, a flush or a compaction, always does the same
work:

1. it computes the cell of every new row;
2. it takes the corrections that are waiting for the same row buckets, and all those that
   belong to the same calls. A compaction takes everything;
3. for each cell it reads the current file, applies the corrections, adds the new rows,
   sorts them and writes a new version;
4. it makes all the new versions current with one transaction of the catalog;
5. it divides the cells that have become [too large](#cells-that-grow-too-much), if the
   table asks for it. A compaction also joins those that have become small.

For a few rows this would mean rewriting whole files. That is why the log exists.

**The files hold whole calls.** Another program reads them without the log. If a call moves
10 units from one row to another, and only one of the two rows reached the files, that
program would find a total that has never existed. So step 2 follows the calls: if one of
them has also changed other row buckets, their corrections come along, with the other calls
that touch them. The price is that the first write after a large correction does its work
too. After correcting a whole day of one sensor, 86,400 rows in 24 files, that write took 0.7
seconds instead of 0.04.

**The log** is shared by all the tables. It is emptied when nothing is waiting. Otherwise,
when it has doubled, starting from 4 MiB, it is rewritten without the records that are no
longer needed.

### Cells that grow too much

Normally the grid is fixed. If some sensors record much more than others, some files become
much larger. With `max_cell_rows(n)`, when a write leaves a file with more than `n` rows its
cell is divided in two halves, and again until they fit or cannot be divided further.

The halves follow the same formulas with twice the resolution, so a row is still found by
computing:

| Direction | Formula at level `L` |
|---|---|
| Row bucket | `floor(id · 2^L / chunk_rows)` |
| Range | `floor(value · 2^L / size)` |
| Hash | `xxh3(value) % (groups · 2^L)` |

- The catalog only remembers which cells have been divided, and in which direction.
- The direction is chosen by counting the actual rows. A range or a hash is preferred when
  its larger half is within 10% of the best division by row, because it rewrites one cell.
  A division by row rewrites every cell of the row bucket.
- `compact` and `rebalance` join two halves again when one is empty, or when both have at
  most `n / 4` rows. Divisions by row are permanent.
- Cells that were small from the beginning are never joined. A grid that is too fine stays
  too fine.

### The manifest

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

It is replaced in one step after every write to the files, so a reader always finds a
complete list. The [guide](guide.md#share-the-files) shows how to use it.

`collect_garbage(table, min_age)` deletes the files that are neither in the manifest nor in
a view of this process. The age of a file starts when it leaves the manifest, because that is
when other programs stop finding it. It is the date of the file, which is renewed just before
the manifest is replaced. If a date cannot be renewed, the old manifest stays.

A manifest that cannot be replaced, for example because the disk is full, is an error for
`compact`, `flush_hot_buffer` and `rebalance`, which can be repeated. For `insert` it is only
a warning in the diagnostic log of the program: the rows are saved, and an error would make
the program save them twice. The next write to the table tries again.

### Opening a database

`ChunkDb::open` does this, in order:

1. it reads `FORMAT`, and refuses a database written by a newer library;
2. it opens the catalog and loads the tables. If the catalog is locked, because the database
   is open elsewhere or has just been closed, it waits for five seconds at most;
3. it checks that nothing is missing, as described below;
4. it reads the log, and skips what the files already contain. A damaged record stops the
   opening and leaves the log as it is, to be examined;
5. it checks the counter of the generated identifiers;
6. it rewrites the log without the records that are no longer needed, converts the catalog of
   an older release, and replaces the manifests that are out of date.

Before step 5 nothing changes outside the folder of the catalog. So a copy that has been
refused can be completed, and opened again.

**What is checked.** A copy with a missing part would look like a database with fewer rows, so
it is refused. The catalog must be there with its content, and every table must have its
folder. Every current Parquet file must exist, and end as such a file ends. The parts must
also be of the same moment: a manifest cannot be ahead of the catalog, no file can be in a
cell that has since been divided, and neither a folder nor the log can name a table that the
catalog does not know.

One thing cannot be noticed: a log that lacks its end looks like one that was interrupted by a
crash. Its last changes would be missing.

**Formats.** Release 0.6.1 writes format 2. In the catalog, the name of a table is now stored
with its length. Before, two names such as `pumps` and `pumps_` could give the same key, and a
file of one table could be taken for a file of the other. Databases of format 1, written by
release 0.6.0, and those without `FORMAT`, from 0.5 or earlier, are converted when they are
opened. The older releases [must not open them](../CHANGELOG.md#upgrading-a-database)
afterwards.

### Inside a Parquet file

- **Order.** Rows are sorted by the ranges, then by the hashes, then by identifier. In the
  usual table: by time, then by sensor.
- **Blocks.** At most 8,192 rows each, which Parquet calls *row groups*. Small blocks let a
  query skip more.
- **Encoding.** For each column of numbers the writer estimates the size of every encoding on
  a sample, and takes the smallest: a dictionary for values that repeat, differences for
  integers that grow regularly, the plain values otherwise.
- **Compression.** Snappy.
- **Bloom filters.** Other programs can use them to skip blocks in hash columns.
  ChunkDB does not read them. For text, the writer counts distinct values in each
  sorted block and sizes the filters for the largest count in the file.

Which conditions let a query skip something:

| Condition | Skips files | Skips blocks |
|---|---|---|
| `eq` on a hash column | yes | `Int64` and text |
| any comparison except `neq` on a range column | yes | yes |
| the same on the signed integer used as identifier | yes | `Int64` |
| the same on other `Int64`, `Timestamp` and decimal columns, `eq` on text | no | yes, if near rows have near values |
| `neq` | no | no |
| `a` or `b` | no | no. Only the conditions outside the `or` help |

When scanning a file, the reader includes any block that may hold a matching
correction, whatever its minimum and maximum say.

For a range of identifiers or integer primary keys, the reader can skip changes
outside the range in the buffer. It can also answer directly from the latest
overlapping correction if it contains every requested identifier in order.
This second shortcut requires a single file in column group zero for the cell
being read and a table without extra range or hash dimensions.
The writer must have verified the integer key against every identifier in the
first column group of that file version, and the result must still be in cache.
The reader still applies all the query conditions and selects the requested columns.

Earlier versions accepted changes without the same checks. Both shortcuts skip
lists that contain changes recovered from the log or added through the low-level
`PatchLog::record` method. Those lists follow the ordinary read path.

### Threads and locks

One process at a time opens a database. Its threads can share a `ChunkDb`:

| | waits for writes to the same table | waits for writes to other tables |
|---|---|---|
| A query | no | no |
| A write | yes, one at a time | briefly, for the log and the catalog |

- Compaction and garbage collection count as writes. While the waiting rows are being
  written to Parquet, new measurements for that table wait.
- Queries are futures without a runtime. They work on the threads of
  [Rayon](https://github.com/rayon-rs/rayon), and the thread that awaits them is busy until
  they finish.
- The list of files, the waiting changes and the whole result of a query are in memory. A
  cache of at most 64 MiB keeps corrected cells, and the identifiers of the cells being
  written.

*For who changes the code.* The boundary between readers and writers is the `chunk_index`
lock of the catalog. A write swaps the files and forgets the changes they now contain under
one write guard, and a view copies both under one read guard. The disk is not touched under
it, except when a table is loaded for the first time. Locks are taken in this order: table
write lock, transaction counter, log, `chunk_index`, waiting changes, pins and cache.

---

## Part 3: the reasons

### Why it is like this

Each choice was tested against its alternative in December 2026. The
[original reports](https://github.com/xandral/chunk_db/tree/1c1e85ae7893536c99c7932083d75f471d9b529a/docs),
in Italian, have the methods and the data.

| Choice | Alternative | What the tests showed |
|---|---|---|
| Ordinary Parquet | a binary format of our own | It read one second of one sensor in 0.01 ms, against 0.6 of DuckDB. But it took 37 MiB instead of 9–11, and no other program could read it |
| The same layout in every cell | dense arrays in full cells, B-trees in sparse ones | In memory, choosing between the two saved 45% over arrays everywhere. A single compact layout, a bitmap and the values present, saved 49% |
| A fixed grid | dividing full cells | With uneven sensors, reading 1% of the time went from 9.3 to 3.4 ms, and loading from 1.5 to 7.7 s. With random identifiers no cell was ever divided. So it is an option |
| Corrections wait in the log | writing the waiting rows to the files before each correction | That writing took 88% of the time of a correction |
| Not a general database | competing on totals and SQL | DuckDB sums 25 million rows in 6 ms, ChunkDB in more than 150 |

### What could come next

A trial with real measurements comes first: it tells which of these matter.

1. **Replace the aging dependencies**, together. `bincode` 1 and `serde_yaml` are no longer
   maintained, and `sled` announces a new file format. It needs a format 3 that converts the
   existing databases.
2. **Accept new rows while the waiting ones are being written to Parquet.**
3. **Return results as a stream**, instead of holding them in memory.
4. **Put several cells in one file.** It would remove the problem of small files, and is the
   largest change. A
   [design proposal](https://github.com/xandral/chunk_db/blob/1c1e85ae7893536c99c7932083d75f471d9b529a/docs/design.md),
   in Italian, describes it.

### Source map

| Path | Content |
|---|---|
| [`src/api/database.rs`](../src/api/database.rs) | `ChunkDb` and `TableBuilder`: opening, tables, garbage collection |
| [`src/config/table_config.rs`](../src/config/table_config.rs) | definitions of the tables, and their validation |
| [`src/write/batch_insert.rs`](../src/write/batch_insert.rs) | every write: new rows, corrections, compaction, division and joining of cells |
| [`src/write/patch_log.rs`](../src/write/patch_log.rs), [`patch_wal.rs`](../src/write/patch_wal.rs) | waiting changes in memory, and their log on disk |
| [`src/write/patch_apply.rs`](../src/write/patch_apply.rs) | applying waiting changes to rows |
| [`src/write/auto_compaction.rs`](../src/write/auto_compaction.rs) | compaction in the background |
| [`src/write/stream_insert.rs`](../src/write/stream_insert.rs) | `StreamInserter` |
| [`src/catalog/version_catalog.rs`](../src/catalog/version_catalog.rs) | current files, views, counters |
| [`src/partitioning/`](../src/partitioning) | the formulas of the grid, and the cells that have been divided |
| [`src/storage/`](../src/storage) | file names, Parquet writer, manifest, `FORMAT`, cache |
| [`src/query/query_builder.rs`](../src/query/query_builder.rs), [`filter.rs`](../src/query/filter.rs) | the query API |
| [`src/query/pruning.rs`](../src/query/pruning.rs), [`direct_executor.rs`](../src/query/direct_executor.rs) | choosing the files, reading them, filtering |

The tests in [`tests/`](../tests) and
[`src/write/crash_tests.rs`](../src/write/crash_tests.rs) compare the engine with independent
models of the data: `engine_contract` for the rows, `recovery_contract` and `crash_tests` for
opening again, `concurrent_reads` for views, `external_files` for the manifest. `readme`
checks that the code in the documents is the code of the examples.
