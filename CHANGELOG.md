# Changelog

These versions are stages of development. The library has not been published on
crates.io yet, and `Cargo.toml` still says 0.1.0.

## 0.6 — December 2026

Makes the library ready for a first trial with real measurements. The
architecture is the same.

**If you used an earlier version, upgrade.** Version 0.5 could lose confirmed
corrections: it happened in 5 trials out of 5 after a compaction followed by the
end of the process.

### Added

- `manifest.json` in every table lists its current files, for other programs.
- Filters on floating-point columns, `sum_f64`, `min_f64` and `max_f64`.
- The `FORMAT` file. The library refuses a database newer than itself, or an
  incomplete copy, without changing it.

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
  catalog stayed locked for a moment. Opening now waits, for five seconds at most.

### Changes to the API

- `Filter::gt`, `gte`, `lt`, `lte` and `between` also accept decimals. An integer
  literal beyond `i32` now needs a suffix, such as `3_000_000_000_i64`.
- `sum`, `min` and `max` remain for integers. On other columns the error names the
  `_f64` variant.
- `BatchInserter`, `DirectExecutor` and `CompactionHandle` are obtained from
  `ChunkDb`. Their `new` functions are no longer public.
- `HashRegistry::new` takes only the number of groups.
- Rust 1.91 or later is required.

### Upgrading a database

1. Stop the program and copy the whole directory of the database, `wal` included.
2. Open it with the new version. The first opening checks all the generated
   identifiers and can take longer.
3. Do not open it with an older version again, which could discard pending
   changes. To go back, use the copy.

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
