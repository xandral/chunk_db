"""Warm DuckDB reads of three equivalent Parquet layouts from the telemetry demo.

python3 benchmarks/telemetry_duckdb.py time.parquet sorted.parquet adaptive.parquet --native
"""

import argparse
from collections import Counter
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter_ns

import duckdb


START = 1_735_689_600_000
WARMUP = 5


def cases(i, cycles):
    base = (i % cycles) * 600_000
    offset = base + (i * 17_713) % 575_000
    yield "burst_100ms", "motor-002", base + 300_000 + (i * 977) % 29_900, 100
    yield "frequent_1s", "motor-001", offset, 1_000
    yield "rare_20s", f"motor-{13 + (i * 13) % 88:03}", offset, 20_000
    yield "all_1s", None, offset, 1_000
    yield "full_summary", None, 0, None


def bounds(db, path):
    # Estimate candidates from independent min/max statistics, not actual I/O.
    return db.execute("""
        SELECT min(stats_min_value) FILTER (WHERE path_in_schema = 'sensor'),
               max(stats_max_value) FILTER (WHERE path_in_schema = 'sensor'),
               (min(stats_min_value) FILTER (WHERE path_in_schema = 'timestamp'))::BIGINT,
               (max(stats_max_value) FILTER (WHERE path_in_schema = 'timestamp'))::BIGINT
        FROM parquet_metadata(?) GROUP BY row_group_id
    """, [str(path)]).fetchall()


def candidates(groups, sensor, lo, hi):
    return sum(
        (sensor is None or ((a is None or a <= sensor) and (b is None or b >= sensor)))
        and (hi is None or ((t0 is None or t0 < hi) and (t1 is None or t1 >= lo)))
        for a, b, t0, t1 in groups
    )


def verify(db, name):
    for left, right in [("by_time", name), (name, "by_time")]:
        diff = f"SELECT * FROM {left} EXCEPT ALL SELECT * FROM {right}"
        if db.execute(f"SELECT count(*) FROM ({diff})").fetchall()[0][0]:
            raise ValueError(f"{left} and {right} differ in values or multiplicity")


def measure(db, layouts, runs):
    names = list(layouts)
    last = db.execute('SELECT max("timestamp") FROM by_time').fetchall()[0][0]
    cycles = 1 + (last - START) // 600_000
    if cycles < 1:
        raise ValueError("Expected an input produced by telemetry generate")
    print("case layout p50_ms median_rows median_candidate_groups")
    for windows in zip(*(cases(i, cycles) for i in range(WARMUP + runs))):
        times = {name: [] for name in names}
        counts = {name: [] for name in names}
        rows = []
        for i, (label, sensor, offset, width) in enumerate(windows):
            lo = START + offset
            hi = lo + width if width else None
            sql = 'SELECT sensor, "timestamp", temperature_c, vibration_mm_s FROM {}'
            params = []
            if width:
                sql += ' WHERE "timestamp" >= ? AND "timestamp" < ?'
                params = [lo, hi]
                if sensor:
                    sql += " AND sensor = ?"
                    params.append(sensor)
            else:
                sql = "SELECT count(temperature_c), max(vibration_mm_s), min(rpm) FROM {}"
            # Rotate the first layout and check every result outside the timed section.
            results = {}
            for j in range(len(names)):
                name = names[(i + j) % len(names)]
                query = sql.format(name)
                start = perf_counter_ns()
                result = db.execute(query, params).fetchall()
                elapsed = (perf_counter_ns() - start) / 1e6
                results[name] = Counter(result)
                if i >= WARMUP:
                    times[name].append(elapsed)
                    if layouts[name] is not None:
                        counts[name].append(candidates(layouts[name], sensor, lo, hi))
            if not results["by_time"] or any(r != results["by_time"] for r in results.values()):
                raise ValueError(f"Empty or inconsistent results for {label} at {lo}")
            if i >= WARMUP:
                rows.append(sum(results["by_time"].values()))
        for name in names:
            groups = median(counts[name]) if counts[name] else "-"
            print(label, name, f"{median(times[name]):.4f}", median(rows), groups)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("by_time", "by_sensor", "adaptive"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--native", action="store_true", help="Also test DuckDB COPY and a sorted native table")
    parser.add_argument("--runs", type=int, default=31)
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "native.duckdb"
        with duckdb.connect(str(path) if args.native else ":memory:") as db:
            threads = db.execute("SELECT current_setting('threads')").fetchall()[0][0]
            print(f"DuckDB {duckdb.__version__}, threads={threads}, warmup={WARMUP}, runs={args.runs}")
            print("Wall time includes SQL execution and Python fetchall. Candidate groups are estimates.")
            layouts = {}
            for name in ("by_time", "by_sensor", "adaptive"):
                source = getattr(args, name).resolve(strict=True)
                db.read_parquet(str(source), hive_partitioning=False).create_view(name)
                layouts[name] = bounds(db, source)
                print(f"{name} bytes={source.stat().st_size} groups={len(layouts[name])}")
            if args.native:
                db.execute('CREATE TABLE by_native AS SELECT * FROM by_time ORDER BY sensor, "timestamp"')
                db.execute("CHECKPOINT")
                exported = Path(tmp) / "copy.parquet"
                db.execute("COPY by_native TO ? (FORMAT PARQUET)", [str(exported)])
                db.read_parquet(str(exported), hive_partitioning=False).create_view("by_copy")
                layouts["by_copy"] = bounds(db, exported)
                print(f"by_copy bytes={exported.stat().st_size} groups={len(layouts['by_copy'])}")
                layouts["by_native"] = None
                print(f"by_native bytes={path.stat().st_size}")
            for name in list(layouts)[1:]:
                verify(db, name)
            print("EXCEPT ALL in both directions passed for every layout.")
            measure(db, layouts, args.runs)


if __name__ == "__main__":
    main()
