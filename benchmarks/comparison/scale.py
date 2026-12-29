"""The operations of examples/archive_scale.rs on DuckDB, synced as strictly.

python scale.py 24-base.csv WORK_DIR COPIES [CHUNKDB_TABLE]

With the folder of the table that archive_scale has written, DuckDB also reads
the Parquet files of ChunkDB.
"""
import csv
import json
import os
import sys
import time

import duckdb

SPAN = 144_000


def timed(operation):
    start = time.perf_counter()
    operation()
    return (time.perf_counter() - start) * 1e3


def measure(name, times, operation):
    times = sorted(operation(i) for i in range(times))
    ms = [times[(len(times) - 1) * percent // 100] for percent in (50, 95)]
    print(f"  {name:32s} p50 {ms[0]:8.2f} ms  p95 {ms[1]:8.2f} ms")


def main():
    source, work, copies = sys.argv[1], sys.argv[2], int(sys.argv[3])
    if copies < 3:
        sys.exit("one hour does not fit in fewer than three copies")
    os.makedirs(work)
    path = os.path.join(work, "data.db")
    # FULL also empties the cache of the disk on macOS, like ChunkDB does.
    threads = int(os.environ.get("RAYON_NUM_THREADS", os.cpu_count()))
    db = duckdb.connect(path, config={"threads": threads, "fsync_mode": "FULL"})
    names = "id BIGINT NOT NULL, sensor BIGINT NOT NULL, tick BIGINT NOT NULL, v BIGINT NOT NULL"
    db.execute(f"CREATE TABLE samples ({names})")
    with open(source) as file:
        rows = [tuple(map(int, row)) for row in csv.reader(file)]

    def load():
        types = "{'id': 'BIGINT', 'sensor': 'BIGINT', 'tick': 'BIGINT', 'v': 'BIGINT'}"
        for copy in range(copies):
            db.execute(
                f"INSERT INTO samples SELECT id + ?, sensor, tick + ?, v "
                f"FROM read_csv(?, header = false, columns = {types}) ORDER BY tick, sensor",
                [copy * SPAN * 32, copy * SPAN, source],
            )
        db.execute("CHECKPOINT")

    seconds = timed(load) / 1e3
    size = os.path.getsize(path) / 2**20
    print(f"DuckDB {duckdb.__version__}: {len(rows) * copies} rows, load {seconds:.1f} s, {size:.1f} MiB")
    total = SPAN * copies

    def window(i, ticks, sensor=None, table="samples"):
        start = i * 7_919_993 % (total - ticks)
        query = f"SELECT id, sensor, tick, v FROM {table} WHERE tick >= {start} AND tick < {start + ticks}"
        if sensor is not None:
            query += f" AND sensor = {sensor}"
        found = []
        elapsed = timed(lambda: found.append(db.sql(query).to_arrow_table()))
        assert found[0].num_rows >= ticks // 100
        return elapsed

    def correct(i):
        row = rows[i * 26_007 % len(rows)]
        key = row[0] + i * 7 % copies * SPAN * 32
        return timed(lambda: db.execute("UPDATE samples SET v = v + 1 WHERE id = ?", [key]).fetchall())

    def append(i):
        new = (f"({a + total * 32}, {s}, {t + total}, {v})" for a, s, t, v in rows[i * 73 : i * 73 + 73])
        query = "INSERT INTO samples VALUES " + ", ".join(new)
        return timed(lambda: db.execute(query).fetchall())

    def reads(table):
        query = f"SELECT sum(v) FROM {table}"
        measure("10 s, all sensors", 200, lambda i: window(i, 1_000, table=table))
        measure("1 h, one sensor", 20, lambda i: window(i, 360_000, 3, table))
        measure("sum of everything", 5, lambda i: timed(lambda: db.execute(query).fetchall()))

    reads("samples")
    measure("correct 1 stored row", 40, correct)
    measure("append 73 rows", 60, append)
    measure("10 s, with pending corrections", 60, lambda i: window(i, 1_000))

    if len(sys.argv) > 4:
        with open(os.path.join(sys.argv[4], "manifest.json")) as manifest:
            files = [os.path.join(sys.argv[4], file["path"]) for file in json.load(manifest)["files"]]
        db.execute(f"CREATE TEMP VIEW chunkdb AS FROM read_parquet({files})")
        print(f"DuckDB on the {len(files)} Parquet files of ChunkDB")
        reads("chunkdb")


if __name__ == "__main__":
    main()
