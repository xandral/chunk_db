# Persistent database comparison

The [Italian report](../../docs/confronto-htap-2026-12-23.md) describes the
results and limits. These tests run the workspace version of ChunkDB in a
Python client via a private Rust library built only as a Cargo example.
The client also calls DuckDB and SQLite in process. PostgreSQL uses a
dedicated local server. No database or application data is needed to verify
the recorded results.

## Check the archived measurements

Run these commands from the repository root with Python 3.11 or newer.
The verification commands use only the standard library.

```sh
bench=benchmarks/comparison
result=docs/confronto-htap-2026-12-23
python3 "$bench/test_contract.py"
python3 "$bench/summarize.py" "$result"
python3 "$bench/live.py" --verify --output "$result/allarmi"
python3 "$bench/writers.py" --verify --output "$result/concorrenza"
python3 "$bench/recovery.py" --verify "$result/concorrenza/riavvio.csv"
```

Verification checks file digests, trial coverage, per-client ordering and
counts, overlap counts, matched inputs and final states, and recomputes the
tables. Row-level and snapshot checks run against the databases during the
experiment. The archive contains timings and audit totals, not the returned
sensor measurements.

## Reproduce the workloads

The reference run used macOS on Apple Silicon, Python 3.13, SQLite 3.54,
PostgreSQL 14 and Rust 1.96.1. Use the same Python executable throughout.
For Linux use `.so` for the library and interpret the SQLite `fullfsync`
control only on macOS. Commands below assume a POSIX shell and a fresh,
private working directory on local storage.

```sh
bench=benchmarks/comparison
d=$(mktemp -d /tmp/chunkdb-XXXXXXXX)
echo "$d"
python3.13 -m venv "$d/venv"
py="$d/venv/bin/python"
"$py" -m pip install duckdb==2.0.1 'psycopg[binary]==3.3.10'
export CARGO_TARGET_DIR="$d/target"
cargo build --locked --release --example comparison
lib="$CARGO_TARGET_DIR/release/examples/libcomparison.dylib"
curl -fLSs 'https://archive.ics.uci.edu/static/public/447/condition+monitoring+of+hydraulic+systems.zip' -o "$d/uci.zip"
"$py" "$bench/run.py" prepare "$d/uci.zip" "$d/input"
```

The preparer checks SHA-256 before reading the ZIP. It selects cycles
0, 552, 1104, 1656 for the smaller dataset, every 92nd cycle starting
from zero for the larger one, and cycle 2204 for arrivals. All 17 channels
retain their sample rates. Each cycle occupies 6,000 consecutive ticks.
Values are exact integers in millionths. The client assigns
`id = tick * 32 + sensor`. Cycle boundaries, alarms, arrival times,
delays, edits and deletes are simulated. Source data by N. Helwig,
E. Pignanelli and A. Schütze, [Condition Monitoring of Hydraulic
Systems](https://doi.org/10.24432/C5CW21), UCI, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

### Larger archive

The same trace repeated 24 times, 25.2 million rows, on ChunkDB and on DuckDB
with an equally strict sync. Each program needs a new working directory.

```sh
"$py" -m pip install pyarrow
export RAYON_NUM_THREADS=2
cargo run --locked --release --example archive_scale -- "$d/input/24-base.csv" "$d/scale-chunkdb" 24
"$py" "$bench/scale.py" "$d/input/24-base.csv" "$d/scale-duckdb" 24
```

### Quick validation without a server

```sh
"$py" "$bench/run.py" run --work "$d" --data "$d/input" --output "$d/quick" --smoke --rounds 1 --sizes 4 --engines fixed adaptive duckdb sqlite
"$py" "$bench/summarize.py" "$d/quick-tables" --pack "$d/quick"
```

### Full comparison

Install `initdb`, `postgres` and `pg_ctl` on PATH. The client checks that
the server runs from the private directory below, has TCP disabled and
confirms writes synchronously. Each worker uses a unique schema and only
drops that schema on exit. The server-wide checkpoint is intentional.
Use a private cluster exclusively for these trials.

```sh
(
  set -e
  initdb -D "$d/cluster" --no-locale --encoding=UTF8 --auth-local=trust --auth-host=reject
  pg_ctl -D "$d/cluster" -l "$d/pg.log" -o "-c listen_addresses='' -c unix_socket_directories=$d -p 58963 -c shared_buffers=256MB -c max_parallel_workers_per_gather=1" -w start
  trap 'pg_ctl -D "$d/cluster" -m fast -w stop' EXIT
  "$py" "$bench/run.py" run --work "$d" --data "$d/input" --socket "$d" --output "$d/full" --rounds 5
)
"$py" "$bench/summarize.py" "$d/tables" --pack "$d/full"
"$py" "$bench/summarize.py" "$d/tables"
```

For embedded engines only, omit the server commands and pass
`--engines fixed adaptive duckdb sqlite` to the runner. Use a new output
directory on every run. Source and input digests, repetitions, order and
versions are recorded in the manifest. Each trial starts a fresh process
and database. The order rotates across repetitions and the first dataset
size alternates. Run one suite at a time on an otherwise idle machine.

### Continuous alarm windows

```sh
"$py" "$bench/live.py" --data "$d/input" --work "$d" --library "$lib" --seconds 30 --output "$d/live"
"$py" "$bench/live.py" --verify --output "$d/live"
```

This second experiment measures embedded configurations with and without
corrections and compares two confirmation policies. It adds a macOS SQLite
control with `PRAGMA fullfsync=ON`. The main workload uses the default
setting and `PRAGMA synchronous=FULL`. Each configuration runs once per
policy on a fresh copy. A deferred group has ten original correction
arrivals. The extra `correction,ack` records measure latency from each
original arrival through the shared confirmation. Exclude these records
when counting database calls.

### Abrupt exit after confirmation

```sh
RAYON_NUM_THREADS=2 "$py" "$bench/recovery.py" --data "$d/input" --work "$d" --library "$lib" --output "$d/recovery.csv"
```

The child process exits with code 73 immediately after its last successful
write. Each case uses a private temporary directory. The parent compares
every row at first reopen and again after maintenance and another reopen.
The three cases end with an update, a delete after that update, or an append
after both. They run with three seeds and four embedded configurations.
The PostgreSQL server would outlive the client and is excluded here.

### One or four writers with a concurrent reader

```sh
"$py" "$bench/writers.py" --data "$d/input" --work "$d" --library "$lib" --output "$d/writers"
"$py" "$bench/writers.py" --verify --output "$d/writers"
```

The embedded clients apply 256 two-row changes in total to a fresh
174,720-row database. Each pair spans the first and last minute. Each key
is touched once. One client repeatedly runs a full SUM and verifies that
the opposite deltas cancel. Each writer starts its next transaction after
the previous one returns. A failed operation stops the test. The aggregate
rate uses elapsed time from the first write call to the final acknowledgement.
Read counts differ across engines. A second full comparison after reopen
checks the exact individual values. This measures disjoint writes on the
same table. It does not test conflicting writes on the same row.

### Buffer flush diagnostic

```sh
RAYON_NUM_THREADS=2 cargo run --locked --release --example htap_flush -- "$d/input" > "$d/flush.csv"
```

The Rust example replays 300 buffered batches and 60 immediate corrections
on each grid. It alternates calling `update_rows` alone with flushing the
buffer explicitly just before the same call. The second pass swaps the
assignment at every position. It checks all rows after reopen. There is no
other reader, client-side scheduling delay or intentional sleep. Explicit
flushing splits the measurement into two operations. It does not remove any
work. Its update timing alone is not the confirmation time of a new engine.

## Reading the outputs

- `richieste.csv.gz` records nanoseconds from a common origin per concurrent
  phase. For serial calls due and start are zero. Subtract due from end for
  client latency, start from end for service time and due from start for
  all scheduling delays, including the FIFO backlog. A capture of -1
  means that acquiring the snapshot was not timed separately.
- `esecuzioni.json` records checks, native sizes at phase boundaries and
  overlap counts. PostgreSQL sizes cover the relation and its indexes.
  The WAL position is an offset in the server log. The other engines report
  file lengths including live sidecars. Process RSS includes the Python
  model and the responses retained for validation. It excludes the separate
  PostgreSQL server.
- `latenze.csv` uses nearest-rank percentiles across requests. The main
  file also reports the range of p95 values across trials. The p99 field
  is empty for groups below 100 observations. The `all` rows pool the
  individual operations. Avoid counting them twice.
- `carico.csv` gives each client's completions by the end of the arrival
  interval and any additional time to finish. The effective rate divides
  calls by the larger of that interval and time to the last completion.
  The two readers in `dual` are counted together.
- `costi.csv` reports per-trial import, maintenance, reopen, first scan and
  sizes. Initial readiness includes loading, index creation and maintenance.
  PostgreSQL reconnects to an already-running server. No OS page cache is
  dropped and the scripts do not simulate device failure.

The trial aborts if an observed read cannot match any whole-transaction
prefix between invocation and response. For row results this includes
keys, values and multiplicity. For aggregates this checks the scalar alone.
An independent audit compares every row in the covered data range and the
unfiltered sum at twelve checkpoints per main trial. These checks cover
one writer on one table. They do not prove general serializability.
