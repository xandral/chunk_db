# Benchmarks

What ChunkDB can do today, next to DuckDB, and how to measure it again.

[Results](#results) · [Repeat them](#repeat-them) ·
[Add SQLite and PostgreSQL](#add-sqlite-and-postgresql) ·
[Try different grids](#try-different-grids) · [Experiments](#experiments)

**In short:** ChunkDB takes about a third of the space, saves new rows a little faster and
keeps the files open to other programs. A DuckDB database corrects and reads faster, above
all long periods and totals. On the files of ChunkDB the two complete each other: ChunkDB is
faster on short periods, DuckDB on totals.

## Results

Measured on 29 December 2026 on a Mac laptop: two threads, data already in memory,
every commit synced to the disk, DuckDB 2.0.1. The data are the readings of 17
sensors of a [hydraulic test rig](https://doi.org/10.24432/C5CW21), repeated until
the archive is large enough. "Before" is the code that preceded release 0.6, measured
the day before.

### An archive of 25.2 million rows

Medians. A range covers repeated runs. The size counts everything, also the catalog and
the log. The programs compare every answer with the original data, row by row.

| | Before | ChunkDB 0.6.1 | DuckDB |
|---|---:|---:|---:|
| Size on disk | 377 MiB | **53 MiB** | 144 MiB |
| Add 73 measurements | 13.0 ms | **5.0 ms** | 6.9 ms |
| Correct one measurement | 18.0 ms | 7.0 ms | **4.1–4.3 ms** |
| Read 10 seconds of all sensors | 1.6 ms | 0.8–0.9 ms | **0.6 ms** |
| The same with pending corrections | 28.9 ms | 1.0–1.1 ms | **0.7 ms** |
| Read 1 hour of one sensor | 76 ms | 38–39 ms | **6.3–6.4 ms** |
| Sum everything | 292 ms | 157–177 ms | **6.2–6.6 ms** |
| Import | 17.6 s | 14 s | **3.4 s** |

### DuckDB on the files of ChunkDB

The same archive, when DuckDB reads the Parquet files of ChunkDB instead of its own.

| | ChunkDB | DuckDB |
|---|---:|---:|
| Read 10 seconds of all sensors | **0.8–0.9 ms** | 41 ms |
| Read 1 hour of one sensor | **38–39 ms** | 60–61 ms |
| Sum everything | 157–177 ms | **65–66 ms** |

For a short period DuckDB looks into all the 159 files, while ChunkDB already knows which
ones to open.

### Recording, correcting and reading together

One million rows. For 30 seconds a program records measurements and corrects the
latest ones, while others read 40 times per second. Times include the wait in the
queue. The ranges go from the best to the worst trial.

| | Before | ChunkDB 0.6.1 | DuckDB |
|---|---:|---:|---:|
| 95% of the reads end within | 67–74 ms | 12–13 ms | 11–12 ms |
| Reads slower than 50 ms | 10–11% | 0–0.1% | 0.2–0.4% |
| Correction, median | 85–91 ms | 9–10 ms | 11–12 ms |

### How to read them

- **A DuckDB database reads faster**, above all long periods. Its totals are 25 times
  faster.
- **The size depends on the data.** These sensors have few distinct values, which
  compress well. One million rows take 2.4 MiB, against 6.3 of DuckDB.
- **They change a little from day to day.** On 28 December, with the same programs, 95% of
  the reads of the last table ended within 13–19 ms for ChunkDB and 12–16 for DuckDB.
- **A primary key makes a DuckDB file much larger**: 42 MiB for the same million
  rows, nearly all of it index. The first table has no key. The second has one,
  and gives the same times without it.
- **Not measured:** archives larger than memory, more than 25 million rows, runs
  of several days, other machines.

## Repeat them

You need Rust, Python 3.11 or later, and about 2 GB of disk. Run everything from
the root of the repository, in the same shell. This prepares the programs and the
data:

```sh
d=$(mktemp -d)
python3 -m venv "$d/venv"
"$d/venv/bin/pip" install duckdb==2.0.1 pyarrow
export RAYON_NUM_THREADS=2
cargo build --locked --release --example comparison --example archive_scale
curl -fL 'https://archive.ics.uci.edu/static/public/447/condition+monitoring+of+hydraulic+systems.zip' -o "$d/uci.zip"
"$d/venv/bin/python" benchmarks/comparison/run.py prepare "$d/uci.zip" "$d/input"
```

**The archive of 25.2 million rows** is made of 24 copies of the input. The two programs
compare every answer with the input, row by row:

```sh
target/release/examples/archive_scale "$d/input/24-base.csv" "$d/chunkdb" 24
"$d/venv/bin/python" benchmarks/comparison/scale.py "$d/input/24-base.csv" "$d/duckdb" 24 \
    "$d/chunkdb/samples"
```

**Recording, correcting and reading** takes about nine minutes, and compares SQLite
and the adaptive grid too. On Linux the library is `libcomparison.so`:

```sh
"$d/venv/bin/python" benchmarks/comparison/live.py --work "$d" --data "$d/input" \
    --library target/release/examples/libcomparison.dylib --output "$d/live"
```

The table above comes from its `immediate` mode. DuckDB syncs in its `FULL` mode, which on
macOS is as strict as ChunkDB. SQLite appears twice: `sqlite` with its usual sync, which on
macOS is weaker, and `sqlite_sync` with the strict one.

**Abrupt exits.** The first program ends a process right after a confirmed write, opens the
database again and compares every row. The second kills a process that writes, 3,000 times and
at random moments:

```sh
"$d/venv/bin/python" benchmarks/comparison/recovery.py --work "$d" --data "$d/input" \
    --library target/release/examples/libcomparison.dylib --output "$d/recovery.csv"
CHUNKDB_KILLS=1000 cargo test --release --test random_kills
```

The data are by N. Helwig, E. Pignanelli and A. Schütze, *Condition Monitoring of
Hydraulic Systems*, UCI,
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Delays, alarms and
corrections are simulated.

## Add SQLite and PostgreSQL

`comparison/run.py` sends the same requests to ChunkDB with a fixed and an adaptive
grid, DuckDB, SQLite and PostgreSQL. Every answer is checked against a model of
the data. A quick trial without a server takes less than a minute:

```sh
"$d/venv/bin/python" benchmarks/comparison/run.py run --work "$d" --data "$d/input" \
    --output "$d/quick" --smoke --rounds 1 --sizes 4 --engines fixed adaptive duckdb sqlite
"$d/venv/bin/python" benchmarks/comparison/summarize.py "$d/quick-tables" --pack "$d/quick"
```

For the complete comparison install PostgreSQL, so that `initdb` and `pg_ctl` are
available, and use a server of its own:

```sh
"$d/venv/bin/pip" install 'psycopg[binary]==3.3.10'
initdb -D "$d/cluster" --no-locale --encoding=UTF8 --auth-local=trust --auth-host=reject
pg_ctl -D "$d/cluster" -l "$d/pg.log" -w start \
    -o "-c listen_addresses='' -c unix_socket_directories=$d -p 58963 -c shared_buffers=256MB -c max_parallel_workers_per_gather=1"
"$d/venv/bin/python" benchmarks/comparison/run.py run --work "$d" --data "$d/input" \
    --socket "$d" --output "$d/full"
"$d/venv/bin/python" benchmarks/comparison/summarize.py "$d/tables" --pack "$d/full"
pg_ctl -D "$d/cluster" -m fast -w stop
```

The results have Italian names:

| File | Content |
|---|---|
| `latenze.csv` | percentiles of every operation |
| `carico.csv` | how many requests each client completed, and its delay at the end |
| `costi.csv` | import, compaction, reopening and size |
| `richieste.csv.gz` | every request: when it was due, started and ended, in nanoseconds |
| `esecuzioni.json` | versions, checksums and the outcome of the checks |

`comparison/writers.py` has the same options as `live.py` and measures one or four
threads that write while another reads.

## Try different grids

These programs use invented data and compare grids with each other:

| Command | What it compares |
|---|---|
| `benchmarks/run_parametric.sh quick` | 27 combinations of row buckets, groups and time windows. `full` tries 1,000 and takes hours |
| `benchmarks/run_scaling.sh quick` | the number of columns read, from 1 to 127 of 128 |
| `cargo run --release --example decisive_layout_benchmark -- --profile quick --output layout.csv` | fixed grid, adaptive grid and a single sorted file |
| `cargo run --release --features duckdb-benchmark --example chunkdb_vs_duckdb_benchmark` | eight queries against DuckDB. `-- -h` lists the options. The first build compiles DuckDB and is slow |

The scripts write a report with charts in a new directory. `quick` takes 10–20
minutes and needs GNU `sed`, so it runs on Linux.

## Experiments

They answered the questions that shaped the
[architecture](../docs/architecture.md#why-it-is-like-this). You do not need them to use
the library. The
[original reports](https://github.com/xandral/chunk_db/tree/1c1e85ae7893536c99c7932083d75f471d9b529a/docs),
in Italian, have the methods and the data.

| Program in `examples/` | Question | Answer |
|---|---|---|
| `decisive_layout_benchmark` | A grid of files, or a single sorted file? | The grid is faster for one sensor, the single file for a period of all sensors. A grid that is too fine is the slowest |
| `hybrid_grid` | Dense arrays in full cells and B-trees in sparse ones? | No. A single compact layout saves at least as much memory |
| `telemetry_replay` | Open a cell into an array while it receives many writes? | Not when the values are in order of time |
| `telemetry` | Periods that follow the density of the data? | Close to the best order for every query, but slower than DuckDB's own files |
| `htap_atomic`, `htap_counterexamples`, `htap_bench` | Are reads right while others write, and after an abrupt exit? | They found errors that have been corrected. With `--strict` the first two fail if one returns |
| `htap_flush` | Where does the time of a correction go? | Into writing the waiting rows to Parquet, which corrections no longer do |

Run them with `cargo run --release --example NAME`. `htap_bench` and `telemetry_replay` want
the folder of the original recordings. This continues the commands [above](#repeat-them):

```sh
unzip -q "$d/uci.zip" -d "$d/uci"
cargo run --release --example telemetry_replay -- "$d/uci"
```

`htap_flush` wants `$d/input`. `telemetry` creates its own data: `-- --help` lists its
commands, and [`telemetry/service.py`](../examples/telemetry/service.py) is a small local
HTTP service around it. The other Python files in this folder belong to these experiments.
