"""DuckDB control for the HTAP replay. Pass the folder with base.csv and ops.csv.

Each measured UPDATE is one autocommitted SQL statement. Timings include the
Python DuckDB API, parameter binding and result fetching. The mixed reader uses
a separate cursor. Its bounds use client invocation and return times, which
measure overlapping calls and cannot identify the internal commit instant.
"""
import argparse
from bisect import bisect_left, bisect_right
from concurrent.futures import ThreadPoolExecutor
import csv
from math import ceil
from pathlib import Path
from statistics import median
import sys
from tempfile import TemporaryDirectory
from threading import Barrier, Event
from time import perf_counter_ns as now

import duckdb


BASE = """read_csv(?, header=true,
    columns={'id':'BIGINT','sensor':'BIGINT','tick':'BIGINT','v':'BIGINT'})"""
SUM = "SELECT sum(v) FROM readings"
UPDATE = "UPDATE readings SET v=? WHERE id=?"
POINT = "SELECT v FROM readings WHERE id=?"


def inputs(folder):
    with (folder / "ops.csv").open(newline="") as f:
        reader = csv.reader(f)
        if next(reader, []) != ["id", "sensor", "tick", "v"]:
            raise ValueError("Unexpected ops.csv header")
        ops = [tuple(map(int, row)) for row in reader]
    if not ops:
        raise ValueError("No updates to replay")
    return str(folder / "base.csv"), ops


def load(db, source, ops):
    db.execute("""CREATE TABLE readings (
        id BIGINT PRIMARY KEY, sensor BIGINT NOT NULL, tick BIGINT NOT NULL, v BIGINT NOT NULL)""")
    db.execute("INSERT INTO readings SELECT * FROM " + BASE, [source])
    db.execute("CHECKPOINT")
    rows, initial = db.execute("SELECT count(*),sum(v) FROM readings").fetchone()
    last = {}
    for key, sensor, tick, v in ops:
        previous = last.get(key)
        if previous is None:
            previous = db.execute("SELECT sensor,tick,v FROM readings WHERE id=?", [key]).fetchone()
        if previous != (sensor, tick, v - 1):
            raise ValueError(f"Expected an increment of an existing row, got id={key}, v={v}")
        last[key] = (sensor, tick, v)
    return rows, initial


def scan(cursor):
    start = now()
    value = cursor.execute(SUM).fetchone()[0]
    return start, now(), value


def write(db, ops):
    updates, points = [], []
    start = now()
    for key, _, _, v in ops:
        before = now()
        db.execute(UPDATE, [v, key])
        after = now()
        result = db.execute(POINT, [key]).fetchone()
        end = now()
        if result != (v,):
            raise ValueError(f"Incorrect point read on id={key}, expected {v}, got {result}")
        updates.append((before, after))
        points.append(end - after)
    return updates, points, start, now()


def mixed(db, cursor, ops):
    barrier, first_scan, stop = Barrier(2), Event(), Event()

    def read_loop():
        scans = []
        barrier.wait()
        try:
            while not stop.is_set():
                scans.append(scan(cursor))
                first_scan.set()
        finally:
            first_scan.set()  # Wake the writer if the first query raises.
        return scans

    with ThreadPoolExecutor(max_workers=1) as pool:
        reader = pool.submit(read_loop)
        barrier.wait()
        first_scan.wait()
        try:
            updates, points, start, end = write(db, ops)
        finally:
            stop.set()
        scans = [q for q in reader.result() if q[0] < end and q[1] > start]
    return updates, points, start, end, scans


def verify(path, source, ops, rows, expected_sum):
    # Rebuild the expected table independently from the CSV and last value per id.
    with duckdb.connect(str(path), read_only=True, config={"threads": 2}) as db:
        if db.execute("SELECT count(*),sum(v) FROM readings").fetchone() != (rows, expected_sum):
            raise ValueError("Count or sum differs after reopen")
        db.execute("CREATE TEMP TABLE latest (id BIGINT, v BIGINT)")
        final = {key: v for key, _, _, v in ops}
        if final:
            db.executemany("INSERT INTO latest VALUES (?, ?)", list(final.items()))
        different = db.execute(f"""
            WITH expected AS (
                SELECT b.id, b.sensor, b.tick, coalesce(l.v, b.v) AS v
                FROM {BASE} AS b LEFT JOIN latest AS l USING(id))
            SELECT count(*) FROM expected AS e FULL JOIN readings AS r USING(id)
            WHERE e.id IS NULL OR r.id IS NULL OR e.sensor != r.sensor
               OR e.tick != r.tick OR e.v != r.v
        """, [source]).fetchone()[0]
        if different:
            raise ValueError(f"{different} rows differ after reopen")


def latencies(label, values):
    values = sorted(values)
    return {
        label + "_p50_us": round(median(values) / 1000, 3) if values else "",
        label + "_p95_us": round(values[ceil(len(values) * .95) - 1] / 1000, 3) if values else "",
    }


def trial(path, source, ops, mode, round_no):
    with duckdb.connect(str(path), config={"threads": 2}) as db:
        rows, initial = load(db, source, ops)
        with db.cursor() as cursor:
            if mode != "sum_only":
                db.execute("BEGIN")
                for key, _, _, v in ops[:3]:
                    db.execute(UPDATE, [v, key])
                    db.execute(POINT, [key]).fetchone()
                db.execute("ROLLBACK")
            for _ in range(3):
                if scan(cursor)[2] != initial:
                    raise ValueError("Wrong baseline sum")
            if mode == "sum_only":
                updates, points = [], []
                start = now()
                scans = [scan(cursor) for _ in ops]
                end = now()
            elif mode == "writer_only":
                updates, points, start, end = write(db, ops)
                scans = []
            else:
                updates, points, start, end, scans = mixed(db, cursor, ops)
            if scan(cursor)[2] != initial + len(updates):
                raise ValueError("Wrong final sum before reopen")

    verify(path, source, ops if updates else [], rows, initial + len(updates))
    # One writer and +1 per UPDATE make every intermediate sum observable.
    starts = [a for a, _ in updates]
    ends = [b for _, b in updates]
    overlap = spanning = violations = 0
    for a, b, value in scans:
        lower = bisect_right(ends, a)
        upper = bisect_left(starts, b)
        overlap += upper > lower
        spanning += bisect_right(ends, b) > lower
        violations += not (initial + lower <= value <= initial + upper)
    return {
        "round": round_no, "mode": mode, "rows": rows, "updates": len(updates),
        "sums": len(scans), "overlap": overlap, "sums_spanning_update_end": spanning,
        "violations": violations, "reopen_ok": 1,
        "elapsed_ms": round((end - start) / 1e6, 3),
        "writer_ms": round((end - start) / 1e6, 3) if updates else "",
        **latencies("update", (b - a for a, b in updates)),
        **latencies("point", points),
        **latencies("sum", (b - a for a, b, _ in scans)),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    source, ops = inputs(args.folder)
    print(f"DuckDB {duckdb.__version__}, threads=2, Python SQL, autocommit", file=sys.stderr)
    modes = ["sum_only", "writer_only", "mixed"]
    output, failed = None, False
    for i in range(args.rounds):
        for mode in modes:
            with TemporaryDirectory() as tmp:
                result = trial(Path(tmp) / "control.duckdb", source, ops, mode, i + 1)
            if output is None:
                output = csv.DictWriter(sys.stdout, fieldnames=result, lineterminator="\n")
                output.writeheader()
            output.writerow(result)
            sys.stdout.flush()
            failed |= result["violations"] > 0 or (mode == "mixed" and not result["overlap"])
        modes = modes[1:] + modes[:1]
    if failed:
        raise SystemExit("SUM bounds violated or mixed run without overlapping calls")


if __name__ == "__main__":
    main()
