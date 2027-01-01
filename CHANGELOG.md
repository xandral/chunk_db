# Changelog

These versions are stages of development. The library has not been published on
crates.io yet.

## Unreleased

- New Parquet files use smaller Bloom filters for text hash columns with few
  different values. Existing files keep their filters until rewritten.
- Queries on a row identifier or an integer primary key can skip unrelated changes
  in the buffer. A correction that covers the whole request can also answer the
  query directly when the stored identifiers have been verified.
- The Cargo package version now matches the documented 0.6.1 release. These changes
  keep database format 2 and require no migration from 0.6.1.

## Upgrading a database

1. Stop the program and copy the whole directory of the database, `wal` included.
2. Open it with the new version. The first opening converts the catalog. From release 0.5
   it also checks all the generated identifiers, and can take longer.
3. Call `compact` once on every table. The files of an older version can hold a part of a
   correction, and this completes it.
4. Do not open it with an older version again. Release 0.6.0 refuses it, but the earlier
   ones find empty tables, and their `collect_garbage` would delete the files. To go back,
   use the copy.

Two kinds of tables need attention:

- **Created from a YAML file with `primary_key`.** Release 0.6.0 and the earlier ones ignored
  the key and numbered the rows. To keep using such a table, add
  `row_id_strategy: Snowflake` to the file.
- **With a text or several columns as identifier, and an ordinary `chunk_rows`.** They work
  as before, but nearly every row has a file of its own. The guide tells
  [how to copy them](docs/guide.md#everything-is-slow-with-thousands-of-small-files) into a
  new table.

## 0.6.1 — December 2026

Only corrections. They come from two outside reviews, and from killing a program that writes
thousands of times.

### Fixed

- **Other programs never find a part of a change.** After a correction of rows in several
  files, a later write could bring only some of them to the Parquet files.
- **Similar names of tables**, such as `pumps` and `pumps_`, no longer block the database.
  Release 0.5 could also delete files that were in use. A database that did not open for this
  reason opens again.
- **An interrupted opening** no longer blocks the database. It happened about once in a
  hundred times that a program was killed while it opened one. Such a database opens again.
- **Incomplete copies are refused.** `open` used to accept a copy without some Parquet files,
  with an empty catalog, or with parts of different moments.
- **`collect_garbage` keeps the files that were just replaced**, also after a crash or when
  the date of a file cannot be changed. It could delete them at once.
- `compact`, `flush_hot_buffer` and `rebalance` return an error when they cannot update
  `manifest.json`. It was only a warning, and other programs kept reading old files.
- `create_table_from_yaml` uses the columns with `primary_key` as identifier, like
  `TableBuilder`.
- A row saved by release 0.5 that was still in the log, once corrected to a missing value, can
  be corrected again.
- `avg` is right for values close to the largest `Float64`. It gave infinity.

### Changed

- With a text or several columns as identifier, `chunk_rows` can be left out, and a small one
  is refused.
- When a table already exists with another definition, the error tells the first difference.
- New errors: `ChunkDbError::Incomplete` and `ChunkDbError::Manifest`.
- The database has format 2.
- `Compactor` and the module `concurrency` are no longer public. Use `ChunkDb::compact`.
- ChunkDB has a license, the [MIT one](LICENSE).

## 0.6 — December 2026

Makes the library ready for a first trial with real measurements. The
architecture is the same.

**If you used an earlier version, upgrade.** Version 0.5 could lose confirmed
corrections: it happened in 5 trials out of 5 after a compaction followed by the
end of the process.

### Added

- `manifest.json` in every table lists its current files, for other programs.
- Filters on floating-point columns, `sum_f64`, `min_f64` and `max_f64`.
- The `FORMAT` file. The library refuses a database newer than itself, and a copy
  without its catalog or its log.

### Changed

- Corrections and deletions are a record in the log, also for rows still in the
  buffer. They used to write the whole buffer to Parquet.
- Queries never wait for a write.
- A pending correction no longer makes a query read its whole cell.
- Numbers are encoded in the smallest of several ways. An archive of 25 million
  rows went from 377 to 53 MiB.
- Automatic compaction runs on its own thread and stops with the database. The
  library no longer needs Tokio.
- The memory cache is limited to 64 MiB.

### Fixed

- The log no longer grows without limit when a correction is never compacted.
- An interrupted `create_table` can be repeated.
- On Linux, opening a database right after closing it sometimes failed, because its
  files stayed locked for a moment. Opening now waits, for five seconds at most.

### Changes to the API

- `Filter::gt`, `gte`, `lt`, `lte` and `between` also accept decimals. An integer
  literal beyond `i32` now needs a suffix, such as `3_000_000_000_i64`.
- `sum`, `min` and `max` remain for integers. On other columns the error names the
  `_f64` variant.
- `BatchInserter`, `DirectExecutor` and `CompactionHandle` are obtained from
  `ChunkDb`. Their `new` functions are no longer public.
- `HashRegistry::new` takes only the number of groups.
- Rust 1.91 or later is required.

## 0.5 — August 2026

- `max_cell_rows` also splits cells by time and by group of sensors, one cell at a
  time. `compact` and the new `rebalance` join small halves again.
- Rows are sorted inside the files, in groups of at most 8,192 rows.
- Bloom filters on the hash columns.

## 0.4 — July 2026

- `insert_buffered`: rows are saved in the log and visible at once, and reach the
  Parquet files later. `StreamInserter` uses it too.
- `collect_garbage` deletes the files that have been replaced.

## 0.3 — July 2026

- Corrections and deletions are saved in a log and survive a crash.

## 0.2 — July 2026

- `max_cell_rows` splits the cells that grow too much, by row identifier.
- The list of files is kept in memory instead of being read for every query.

## 0.1 — February 2026

- First version: a grid of Parquet files, by row identifier, time window and group,
  with column groups and queries that skip files. Corrections, deletions and
  compaction followed in March.
