"""Measure the quickstart layout after closing each database. No query timings."""
import argparse
import json
from pathlib import Path
import subprocess

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as csv
import pyarrow.parquet as pq

from workload import SENSORS, sha

TRACE_SHA = "ab41f473b71a712e34da4d14c3fac88b3cac6ecc87cabc4408e85532cc2d2a98"
SPAN = 144_000
COLUMNS = ["time", "sensor", "value"]
SCHEMA = pa.schema([
    pa.field("time", pa.int64(), False),
    pa.field("sensor", pa.string(), False),
    pa.field("value", pa.float64(), True),
])


class Trace:
    def __init__(self, path, copies):
        assert sha(path) == TRACE_SHA, "use the 24-base.csv produced by run.py prepare"
        raw = csv.read_csv(path, read_options=csv.ReadOptions(
            column_names=["id", "sensor", "tick", "raw"], use_threads=False
        )).combine_chunks()
        ids, sensors, self.ticks, values = (col.to_numpy() for col in raw.columns)
        assert np.all(ids == self.ticks * 32 + sensors) and np.all(np.diff(ids) > 0)
        self.names = pa.array(SENSORS)
        self.sensors = pc.take(self.names, pa.array(sensors))
        self.values = values / 1e6
        self.copies = copies
        # The same (tick, sensor) occurs exactly once within each copy.
        self.index = np.full((SPAN, len(SENSORS)), -1, dtype=np.int32)
        self.index[self.ticks, sensors] = np.arange(len(ids))

    def batches(self):
        for i in range(self.copies):
            times = pa.array((self.ticks + SPAN * i) * 10)
            yield pa.record_batch([times, self.sensors, pa.array(self.values)], schema=SCHEMA)

    def verify(self, batches):
        # ChunkDB sorts the physical files. Check each field and multiplicity
        # without requiring either database to return a specific row order.
        seen = np.zeros((self.copies, len(self.values)), dtype=bool)
        count = 0
        for batch in batches:
            assert all(col.null_count == 0 for col in batch.columns)
            tick, remainder = np.divmod(batch[0].to_numpy(), 10)
            assert not remainder.any() and np.all((0 <= tick) & (tick < SPAN * self.copies))
            sensor = pc.index_in(batch[1], value_set=self.names)
            assert not sensor.null_count
            pos = self.index[tick % SPAN, sensor.to_numpy()]
            assert np.all(pos >= 0)
            assert np.array_equal(batch[2].to_numpy(), self.values[pos])
            seen[tick // SPAN, pos] = True
            count += len(batch)
        assert count == seen.size and seen.all(), "missing or repeated measurements"
        return count


def duck_size(trace, folder, single):
    folder.mkdir()
    path = folder / "measurements.duckdb"
    config = {"threads": 1 if single else 2, "preserve_insertion_order": True}
    with duckdb.connect(str(path), config=config) as db:
        db.execute('CREATE TABLE measurements ("time" BIGINT NOT NULL, '
                   'sensor VARCHAR NOT NULL, "value" DOUBLE)')
        if single:
            inputs = [pa.RecordBatchReader.from_batches(SCHEMA, trace.batches())]
        else:
            inputs = (pa.Table.from_batches([b]) for b in trace.batches())
        for data in inputs:
            db.register("input_data", data)
            db.execute("INSERT INTO measurements SELECT * FROM input_data")
            db.unregister("input_data")
        db.execute("CHECKPOINT")
    size = sum(f.stat().st_size for f in folder.rglob("*") if f.is_file())
    with duckdb.connect(str(path), read_only=True, config=config) as db:
        result = db.sql('SELECT "time", sensor, "value" FROM measurements')
        count = trace.verify(result.to_arrow_reader(65536))
    print(f"DuckDB {duckdb.__version__} inserts={1 if single else trace.copies} "
          f"threads={config['threads']} rows={count} total={size} ({size / 2**20:.2f} MiB)")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("work", type=Path, help="new directory")
    parser.add_argument("--binary", type=Path, default=Path("target/release/examples/readme_size"))
    parser.add_argument("--copies", type=int, default=24)
    args = parser.parse_args()
    if not __debug__ or args.copies < 1:
        parser.error("use a positive copy count and enable Python assertions")
    trace = Trace(args.source, args.copies)
    args.work.mkdir()
    root = args.work / "chunk"
    subprocess.run([args.binary, args.source, root, str(args.copies), ",".join(SENSORS)], check=True)
    table = root / "measurements"
    manifest = json.loads((table / "manifest.json").read_text())
    paths = [table / entry["path"] for entry in manifest["files"]]
    batches = (batch for path in paths for batch in pq.ParquetFile(path).iter_batches(
        columns=COLUMNS, use_threads=False
    ))
    print("Verified ChunkDB rows", trace.verify(batches))
    duck_size(trace, args.work / "duck-batches", single=False)
    duck_size(trace, args.work / "duck-single", single=True)


if __name__ == "__main__":
    main()
