# CLAUDE.md

Guidance for Claude Code (claude.ai/code) when working in this repository.

## Project

ChunkDB is an experimental embedded Rust library that archives sensor measurements
in open Parquet files. A table is a grid of files, addressed by row identifier, time
window, group of sensors and column group, so that queries can skip most of them.

**Read `docs/architecture.md` first.** It is the reference for how the engine works
and why, and ends with a map of the source. `docs/guide.md` is the reference for how the
library is used.

## Commands

```bash
cargo build                               # the library only, fast
cargo test                                # unit, integration, crash and README tests
cargo test NAME                           # tests whose name contains NAME
cargo test --test engine_contract         # one file of tests/
cargo clippy --lib --tests -- -D warnings # as in CI
cargo run --example quickstart            # also sensor_archive, guide, playground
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
  `manifest.json`. Use `add` when rows are saved, because an error would make the caller
  save them twice, and `reorganize` when the call can be repeated. Corrections and
  deletions only write to the log, so they take the lock alone.
- Other programs read the files without the log, so a publication holds whole calls. Take
  the pending changes from `PatchLog::linked`, never those of a single cell.
- A publication (`commit_grid_change`) commits to the catalog first, then swaps the
  files and retires the patches under one write guard of `chunk_index`. No disk access
  under that guard.
- Readers never take the write lock. `VersionCatalog::capture` copies the files and the
  pending patches under one read guard.
- Lock order: write lock, allocation, log, `chunk_index`, patches, pins and cache.
- Pending changes are synced to the log before they become visible. `PatchLog::new()`
  has no log and is for tests.
- Patches hold complete rows. `write_files` projects them onto a column group with
  `project_patches_to_schema`.
- Buffered rows are patches under the key `hot:{table}`. Flushing them twice after a
  crash is harmless, because rows are deduplicated by `__row_id`.
- Garbage collection updates the manifest before deleting anything. A file that leaves the
  manifest gets a new date first, because its age decides when it is deleted.
- `open` refuses an incomplete copy before it writes anything outside the catalog.
- Raise the version in `src/storage/format.rs` when an older library would misread the
  files.

**Reading**

- A row group that may hold a pending correction is read whatever its statistics say.
- Rows of the buffer are added after the scan. If a flush was racing, the copy in the
  files wins.
- The library must not depend on Tokio, which is a development dependency.

## Direction

Release 0.6 made the engine robust. A trial with real measurements comes before new engine
work. `docs/architecture.md` lists what could follow, with a link to the older design
proposal.

## Documentation

Documents are in English and written for people who do not know the code: short
sentences, common words, every term explained where it first appears. There are six, and
each fact has one place:

| File | Content |
|---|---|
| `README.md` | goals, quickstart, usage at a glance, practical examples. Keep it under 200 lines |
| `docs/guide.md` | everything a user needs: every feature, limits, errors |
| `docs/architecture.md` | how it works inside and why. Part 1 can be read by anyone |
| `CHANGELOG.md` | what changed, how to upgrade |
| `benchmarks/README.md` | results, their conditions, how to repeat them, old experiments |
| `CLAUDE.md` | this file |

- Do not add reports, reviews or plans as new files. Put the conclusion in one of these.
- Do not promise what the code does not do. A problem that is found and not corrected goes in
  the guide, until it is.
- The Rust code in `README.md` and `docs/guide.md` is copied from `quickstart.rs`,
  `sensor_archive.rs` and `guide.rs` in `examples/`. `tests/readme.rs` checks it: change
  both.

## Conventions

- Unit tests are inline (`#[cfg(test)] mod tests`), the others are in `tests/`. Test
  databases use `tempfile::tempdir()`.
- Errors use `thiserror`: `ChunkDbError` and `crate::Result` in `src/error.rs`.
