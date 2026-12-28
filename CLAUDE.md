# CLAUDE.md

Guidance for Claude Code (claude.ai/code) when working in this repository.

## Project

ChunkDB is an experimental embedded Rust library that archives sensor measurements
in open Parquet files. A table is a grid of files, addressed by row identifier, time
window, group of sensors and column group, so that queries can skip most of them.

**Read `docs/architecture.md` first.** It is the reference for how the engine works
and why, and ends with a map of the source.

## Commands

```bash
cargo build                               # the library only, fast
cargo test                                # unit, integration, crash and README tests
cargo test NAME                           # tests whose name contains NAME
cargo test --test engine_contract         # one file of tests/
cargo clippy --lib --tests -- -D warnings # as in CI
cargo run --example quickstart            # also sensor_archive, playground
```

The tests do not need DuckDB. Only the `duckdb-benchmark` feature compiles it, and the
first build is very slow. `benchmarks/README.md` has the benchmark commands.

## Rules that the code depends on

**Coordinates**

- `i64_to_ordered_u64` (it flips the sign bit) keeps negative values in order. Row and
  range buckets rely on it everywhere.
- File names must round-trip through `src/storage/chunk_naming.rs`: change parsing and
  formatting together.
- Row bucket formulas use `u128`, so that `u64::MAX` as `chunk_rows` works.

**Writing**

- Every operation that can change the files of a table runs inside
  `BatchInserter::exclusive`, which holds the table's write lock and then refreshes
  `manifest.json`. Corrections and deletions only write to the log, so they take the
  lock alone.
- A publication (`commit_grid_change`) commits to the catalog first, then swaps the
  files and retires the patches under one write guard of `chunk_index`. No disk access
  under that guard.
- Readers never take the write lock. `VersionCatalog::capture` copies the files and the
  pending patches under one read guard.
- Lock order: write lock, compaction lock, allocation, log, `chunk_index`, patches,
  pins and cache.
- Pending changes are synced to the log before they become visible. `PatchLog::new()`
  has no log and is for tests.
- Patches hold complete rows. Compaction and splits project them onto a column group
  with `project_patches_to_schema`.
- Buffered rows are patches under the key `hot:{table}`. Flushing them twice after a
  crash is harmless, because rows are deduplicated by `__row_id`.
- Garbage collection updates the manifest before deleting anything.
- Raise the version in `src/storage/format.rs` when an older library would misread the
  files.

**Reading**

- A row group that may hold a pending correction is read whatever its statistics say.
- Rows of the buffer are added after the scan. If a flush was racing, the copy in the
  files wins.
- The library must not depend on Tokio, which is a development dependency.

## Direction

Release 0.6 made the engine robust. A trial with real measurements comes before new
engine work. `docs/architecture.md` lists what could follow, with a link to the older
design proposal.

## Documentation

Documents are in English, short, and written for people who do not know the code. There
are six, and each fact has one place:

| File | Content |
|---|---|
| `README.md` | what it is for, quickstart, examples, limits |
| `docs/architecture.md` | how it works and why |
| `CHANGELOG.md` | what changed, how to upgrade |
| `benchmarks/README.md` | results, their conditions, how to repeat them |
| `examples/README.md` | the programs that can be run |
| `CLAUDE.md` | this file |

- Do not add reports, reviews or plans as new files. Put the conclusion in one of these.
- The Rust code in `README.md` is copied from `examples/quickstart.rs` and
  `examples/sensor_archive.rs`, and `tests/readme.rs` checks it: change both.

## Conventions

- Unit tests are inline (`#[cfg(test)] mod tests`), the others are in `tests/`. Test
  databases use `tempfile::tempdir()`.
- Errors use `thiserror`: `ChunkDbError` and `crate::Result` in `src/error.rs`.
