# Examples

Run any of them with `cargo run --release --example NAME`.

## Start here

| Program | What it shows |
|---|---|
| `quickstart` | the program of the README: create a table, write, query |
| `sensor_archive` | continuous recording, queries, corrections, deletions, compaction, and the list of files for other programs |
| `playground` | every operation in turn, printing what it finds |

## Measure

| Program | What it measures |
|---|---|
| `query_benchmark` | one query. Change it, and the grid, at the top of the source |
| `archive_scale` | reads and writes on millions of rows |
| `parametric_benchmark`, `column_scaling_benchmark` | many grids and numbers of columns |
| `chunkdb_vs_duckdb_benchmark` | eight queries against DuckDB. It needs `--features duckdb-benchmark` |

The [benchmarks page](../benchmarks/README.md) has the results and the commands.

## Experiments

The questions that shaped the [architecture](../docs/architecture.md#why-it-is-like-this).
They are not needed to use the library. The
[original reports](https://github.com/xandral/chunk_db/tree/1c1e85ae7893536c99c7932083d75f471d9b529a/docs),
in Italian, have the methods and the data.

| Program | Question | Answer |
|---|---|---|
| `decisive_layout_benchmark` | A grid of files, or a single sorted file? | The grid is faster for one sensor, the single file for a period of all sensors. A grid that is too fine is the slowest |
| `hybrid_grid` | Dense arrays in full cells and B-trees in sparse ones? | No. A single compact layout saves at least as much memory |
| `telemetry_replay` | Open a cell into an array while it receives many writes? | Not when the values are in order of time |
| `telemetry` | Time windows that follow the density of the data? | Close to the best order for every query, but slower than DuckDB's own files |
| `htap_atomic`, `htap_counterexamples`, `htap_bench` | Are reads right while others write, and after an abrupt exit? | They found errors that have been corrected. With `--strict` the first two fail if one returns |
| `htap_flush` | Where does the time of a correction go? | Into writing the buffer to Parquet, which corrections no longer do |

`htap_bench` and `telemetry_replay` read the
[original recordings](https://doi.org/10.24432/C5CW21) of a hydraulic test rig.
Pass them the directory `$d/uci`:

```sh
d=$(mktemp -d)
curl -fL 'https://archive.ics.uci.edu/static/public/447/condition+monitoring+of+hydraulic+systems.zip' -o "$d/uci.zip"
unzip -q "$d/uci.zip" -d "$d/uci"
cargo run --release --example telemetry_replay -- "$d/uci"
```

`htap_flush` reads the directory that
[`run.py prepare`](../benchmarks/README.md#repeat-them) creates. `telemetry`
generates its own data: `-- --help` lists its commands. Around it,
[`telemetry/service.py`](telemetry/service.py) is a small local HTTP service.
