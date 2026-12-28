# Benchmarks

[Results](#results) · [Repeat them](#repeat-them) ·
[Add SQLite and PostgreSQL](#add-sqlite-and-postgresql) ·
[Try different grids](#try-different-grids)

## Results

Measured on 28 December 2026 on a Mac laptop: two threads, data already in memory,
every commit synced to the disk, DuckDB 2.0.1. The data are the readings of 17
sensors of a [hydraulic test rig](https://doi.org/10.24432/C5CW21), repeated until
the archive is large enough. "Before" is the code that preceded release 0.6.

### An archive of 25.2 million rows

Medians. A range covers repeated runs.

| | Before | ChunkDB 0.6 | DuckDB |
|---|---:|---:|---:|
| Size on disk | 377 MiB | **53 MiB** | 144 MiB |
| Add 73 measurements | 13.0 ms | **5.0 ms** | 6.9 ms |
| Correct one measurement | 18.0 ms | 7.0 ms | **4.0 ms** |
| Read 10 seconds of all sensors | 1.6 ms | 0.8–1.0 ms | **0.6 ms** |
| The same with pending corrections | 28.9 ms | 1.1–1.2 ms | **0.6–0.7 ms** |
| Read 1 hour of one sensor | 76 ms | 38–40 ms | **6.1 ms** |
| Sum everything | 292 ms | 154–174 ms | **6.0–6.5 ms** |
| Import | 17.6 s | 15–16 s | **3.3 s** |

### Recording, correcting and reading together

One million rows. For 30 seconds a program records measurements and corrects the
latest ones, while others read 40 times per second. Times include the wait in the
queue. The ranges go from the best to the worst trial.

| | Before | ChunkDB 0.6 | DuckDB |
|---|---:|---:|---:|
| 95% of the reads end within | 67–74 ms | 13–19 ms | 12–16 ms |
| Reads slower than 50 ms | 10–11% | 0–0.9% | 0.1–1.3% |
| Correction, median | 85–91 ms | 10–15 ms | 12–17 ms |

### How to read them

- **DuckDB reads faster**, above all long periods. Its totals are 25 times faster.
- **The size depends on the data.** These sensors have few distinct values, which
  compress well. One million rows take 2.4 MiB, against 6.3 of DuckDB.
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

**The archive of 25.2 million rows** is made of 24 copies of the input:

```sh
target/release/examples/archive_scale "$d/input/24-base.csv" "$d/chunkdb" 24
"$d/venv/bin/python" benchmarks/comparison/scale.py "$d/input/24-base.csv" "$d/duckdb" 24
```

**Recording, correcting and reading** takes about nine minutes, and compares SQLite
and the adaptive grid too. On Linux the library is `libcomparison.so`:

```sh
"$d/venv/bin/python" benchmarks/comparison/live.py --work "$d" --data "$d/input" \
    --library target/release/examples/libcomparison.dylib --output "$d/live"
```

The table above comes from its `immediate` mode, with one difference. The program
leaves DuckDB in its default sync mode, which on macOS is less strict. For the
table it was `FULL`, which `comparison/scale.py` shows how to set.

**Abrupt exits.** This ends a process right after a confirmed write, reopens the
database and compares every row:

```sh
"$d/venv/bin/python" benchmarks/comparison/recovery.py --work "$d" --data "$d/input" \
    --library target/release/examples/libcomparison.dylib --output "$d/recovery.csv"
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

The other Python files here belong to the
[experiments](../examples/README.md#experiments).
