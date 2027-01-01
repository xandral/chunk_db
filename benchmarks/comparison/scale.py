"""The operations and checks of examples/archive_scale.rs on DuckDB, synced as strictly.

python scale.py 24-base.csv WORK_DIR COPIES [CHUNKDB_TABLE]

With the folder of the table that archive_scale has written, DuckDB also reads
the Parquet files of ChunkDB.
"""
import csv
import json
import os
import sys
import time
from bisect import bisect_left

import duckdb
import pyarrow as pa
import pyarrow.compute as pc

SPAN = 144_000
NAMES = ["id", "sensor", "tick", "v"]
CORRECTIONS = 40
APPENDS = 60
BATCH_ROWS = 73


def timed(operation):
    start = time.perf_counter()
    operation()
    return (time.perf_counter() - start) * 1e3


def measure(name, times, operation):
    times = sorted(operation(i) for i in range(times))
    ms = [times[(len(times) - 1) * percent // 100] for percent in (50, 95)]
    print(f"  {name:32s} p50 {ms[0]:8.2f} ms  p95 {ms[1]:8.2f} ms")


def expected(trace, ticks, corrected, start, end, sensor):
    """What a window must return: the rows of the trace, moved to their copy and corrected.

    It touches only those rows, to leave the caches of the processor as they are."""
    copies = []
    for copy in range(start // SPAN, (end - 1) // SPAN + 1):
        first, last = (bisect_left(ticks, tick - copy * SPAN) for tick in (start, end))
        part = trace.slice(first, last - first)
        moved = pa.table([pc.add(part["id"], copy * SPAN * 32), part["sensor"],
                          pc.add(part["tick"], copy * SPAN), part["v"]], NAMES)
        copies.append(moved if sensor is None else moved.filter(pc.equal(moved["sensor"], sensor)))
    rows = pa.concat_tables(copies)
    changed = pc.is_in(rows["id"], pa.array(sorted(corrected), pa.int64()))
    return rows.set_column(3, "v", pc.add(rows["v"], changed.cast(pa.int64())))


def main():
    if not __debug__:
        sys.exit("enable Python assertions to check the benchmark results")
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
    trace = pa.table([pa.array(column, pa.int64()) for column in zip(*rows)], NAMES)
    trace_ticks = [row[2] for row in rows]  # in order
    total_v = sum(row[3] for row in rows) * copies
    corrected = set()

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
    size = sum(file.stat().st_size for file in os.scandir(work)) / 2**20
    print(f"DuckDB {duckdb.__version__}: {len(rows) * copies} rows, load {seconds:.1f} s, {size:.1f} MiB")
    total = SPAN * copies

    def window(i, ticks, sensor=None, table="samples"):
        start = i * 7_919_993 % (total - ticks)
        query = f"SELECT id, sensor, tick, v FROM {table} WHERE tick >= {start} AND tick < {start + ticks}"
        if sensor is not None:
            query += f" AND sensor = {sensor}"
        found = []
        elapsed = timed(lambda: found.append(db.sql(query).to_arrow_table()))
        # The corrections are in the log of ChunkDB, not yet in its files.
        changes = corrected if table == "samples" else ()
        rows = expected(trace, trace_ticks, changes, start, start + ticks, sensor)
        assert found[0].sort_by("id").equals(rows), f"wrong rows from tick {start}"
        return elapsed

    def total_of(table):
        found = []
        elapsed = timed(lambda: found.extend(db.execute(f"SELECT sum(v) FROM {table}").fetchall()))
        assert found == [(total_v,)]
        return elapsed

    def correct(i):
        row = rows[i * 26_007 % len(rows)]
        key = row[0] + i * 7 % copies * SPAN * 32
        corrected.add(key)
        return timed(lambda: db.execute("UPDATE samples SET v = v + 1 WHERE id = ?", [key]).fetchall())

    def append(i):
        start = i * BATCH_ROWS
        new = (f"({a + total * 32}, {s}, {t + total}, {v})"
               for a, s, t, v in rows[start : start + BATCH_ROWS])
        query = "INSERT INTO samples VALUES " + ", ".join(new)
        return timed(lambda: db.execute(query).fetchall())

    def verify_writes():
        # Check the live table only. The external Parquet files still hold the initial rows.
        assert len(corrected) == CORRECTIONS
        for key in corrected:
            tick = key // 32
            found = db.sql(
                "SELECT id, sensor, tick, v FROM samples WHERE tick = ? ORDER BY id",
                params=[tick],
            ).to_arrow_table()
            want = expected(trace, trace_ticks, corrected, tick, tick + 1, None)
            assert key in want["id"].to_pylist(), f"unknown ID {key}"
            assert found.equals(want), f"wrong correction at ID {key}"

        added = APPENDS * BATCH_ROWS
        found = db.execute("SELECT id, sensor, tick, v FROM samples WHERE tick >= ? ORDER BY id",
                           [total]).fetchall()
        assert len(found) == added, "wrong number of appended rows"
        for row, (key, sensor, tick, v) in zip(found, rows[:added], strict=True):
            assert row == (key + total * 32, sensor, tick + total, v), row
        count = db.execute("SELECT count(*) FROM samples").fetchone()[0]
        assert count == len(rows) * copies + added, f"wrong row count {count}"
        print(f"  verified {CORRECTIONS} corrections, {added} appended rows, {count} rows in total")

    def reads(table):
        measure("10 s, all sensors", 200, lambda i: window(i, 1_000, table=table))
        measure("1 h, one sensor", 20, lambda i: window(i, 360_000, 3, table))
        measure("sum of everything", 5, lambda i: total_of(table))

    reads("samples")
    measure("correct 1 stored row", CORRECTIONS, correct)
    measure("append 73 rows", APPENDS, append)
    measure("10 s, with pending corrections", 60, lambda i: window(i, 1_000))

    if len(sys.argv) > 4:
        with open(os.path.join(sys.argv[4], "manifest.json")) as manifest:
            files = [os.path.join(sys.argv[4], file["path"]) for file in json.load(manifest)["files"]]
        db.execute(f"CREATE TEMP VIEW chunkdb AS FROM read_parquet({files})")
        print(f"DuckDB on the {len(files)} Parquet files of ChunkDB")
        reads("chunkdb")

    verify_writes()


if __name__ == "__main__":
    main()
