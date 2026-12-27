"""Read identical fault windows from compact grids, indexed series and DuckDB.

Build with cargo build --release --example telemetry_replay, then pass the
directory containing the UCI hydraulic text files. CSV is written to stdout.
"""
import argparse
from array import array
import csv
from math import ceil
from pathlib import Path
from random import Random
from statistics import median
import struct
import subprocess
import sys
from tempfile import TemporaryDirectory

import duckdb
from telemetry_duck_native import PreparedReader

SENSORS = "PS1 PS2 PS3 PS4 PS5 PS6 EPS1 FS1 FS2 TS1 TS2 TS3 TS4 VS1 CE CP SE".split()
STEPS = [1] * 7 + [10] * 2 + [100] * 8
TICKS = 6000
RUST = ("grid_time", "grid_sensor", "series")
ROW = struct.Struct("<qqq")


def reference(data, stride):
    # Independent of the Rust exporter, offset tables and SQL.
    source = []
    for name in SENSORS:
        with (data / (name + ".txt")).open("rb") as f:
            source.append([array("q", (round(float(x) * 1_000_000) for x in line.split()))
                           for i, line in enumerate(f) if i % stride == 0])
    return source


def truth(source, lo, hi, sensor):
    cycle = lo // TICKS
    base = cycle * TICKS
    rows = []
    for s in range(len(SENSORS)) if sensor is None else [sensor]:
        step = STEPS[s]
        for j in range((lo - base + step - 1) // step, (hi - base + step - 1) // step):
            rows.append((s, base + j * step, source[s][cycle][j]))
    return rows


def setup(folder, cycles):
    path = folder / "history.duckdb"
    names = []
    with duckdb.connect(str(path)) as db:
        db.execute("SET threads=1")
        db.execute("""CREATE TABLE native_time AS
            SELECT * FROM read_csv(?, header=false,
                columns={'sensor':'BIGINT','tick':'BIGINT','v':'BIGINT'})
            ORDER BY tick,sensor""", [str(folder / "source.csv")])
        db.execute("CREATE TABLE native_sensor AS SELECT * FROM native_time ORDER BY sensor,tick")
        for order in ["time", "sensor"]:
            table = f"native_{order}"
            names.append(table)
            for group in [8192, 65536]:
                name = f"pq_{order}_{group}"
                file = folder / (name + ".parquet")
                db.execute(f"COPY {table} TO ? (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE {group})",
                           [str(file)])
                db.read_parquet(str(file)).create_view(name)
                names.append(name)
        for name in names:
            if db.execute(f"SELECT count(*) FROM {name}").fetchone()[0] != cycles * 43680:
                raise ValueError(f"Incorrect row count in {name}")
        db.execute("CHECKPOINT")
    return path, names


def rust_read(proc, name, params):
    proc.stdin.write((name + " " + " ".join(map(str, params)) + "\n").encode())
    proc.stdin.flush()
    ns, n = map(int, proc.stdout.readline().split())
    raw = proc.stdout.read(n * ROW.size)
    if len(raw) != n * ROW.size:
        raise EOFError("Incomplete history response")
    return ns, list(ROW.iter_unpack(raw))


def cases(rng, cycles, count):
    for label, width, sensors in [
        ("fast_1s", 100, range(7)), ("fast_10s", 1000, range(7)),
        ("slow_10s", 1000, range(9, 17)), ("all_1s", 100, None),
        ("all_10s", 1000, None), ("all_60s", 6000, None),
    ]:
        n = count if width < TICKS else min(18, count)
        order = list(range(cycles))
        rng.shuffle(order)
        for i in range(-9, n):
            cycle = order[(i+9) % cycles]
            lo = cycle*TICKS + rng.randrange(TICKS - width + 1)
            yield label, i, lo, lo + width, rng.choice(sensors) if sensors else None


def measure(proc, db, names, source, runs, seed, repeat):
    for name in names:
        sql = f"SELECT sensor,tick,v FROM {name} WHERE tick>=? AND tick<?"
        db.prepare(name, sql)
        db.prepare(name + "_one", sql + " AND sensor=?")
    readers = list(RUST) + (names or ["chronological"])
    times = {}
    out = csv.writer(sys.stdout, lineterminator="\n")
    out.writerow("case,run,layout,lo,hi,sensor,rows,ns".split(","))
    for label, i, lo, hi, s in cases(Random(seed), len(source[0]), runs):
        params = (lo, hi) if s is None else (lo, hi, s)
        expected = truth(source, lo, hi, s)
        # Rotate the starting layout to balance order effects.
        first = i % len(readers)
        for name in readers[first:] + readers[:first]:
            for _ in range(2 if repeat else 1):
                if name not in names:
                    ns, rows = rust_read(proc, name, params)
                else:
                    ns, rows = db.read(name if s is None else name + "_one", *params)
                rows.sort()
                if rows != expected:
                    raise ValueError(f"Mismatch in {name}, {label}, {params}, {len(rows)} rows")
            if i >= 0:
                times.setdefault((label, name), []).append(ns)
                out.writerow([label, i, name, lo, hi, s, len(rows), ns])
    print("case layout p50_us p95_us", file=sys.stderr)
    for (label, name), ns in sorted(times.items()):
        print(label, name, round(median(ns)/1000, 2),
              round(sorted(ns)[ceil(len(ns)*.95)-1]/1000, 2), file=sys.stderr)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("data", type=Path)
    parser.add_argument("--stride", type=int, default=21)
    parser.add_argument("--runs", type=int, default=90)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--repeat", action="store_true", help="Run each query twice and record only the second read")
    parser.add_argument("--direct", action="store_true", help="Isolate the four Rust file layouts")
    args = parser.parse_args()
    if args.stride < 1 or args.runs < 1 or args.runs % (4 if args.direct else 9):
        parser.error("Use a positive stride and a positive multiple of the number of readers")
    print(f"DuckDB {duckdb.__version__}, threads=1, seed={args.seed}", file=sys.stderr)
    with TemporaryDirectory() as tmp:
        folder = Path(tmp) / "archive"
        cmd = ["target/release/examples/telemetry_replay", str(args.data),
               "--stride", str(args.stride), "--history", str(folder)]
        with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
            try:
                status, cycles, index = proc.stdout.readline().split()
                if status != b"ready":
                    raise RuntimeError("Archive creation failed")
                source = reference(args.data, args.stride)
                if len(source[0]) != int(cycles):
                    raise ValueError("Cycle count differs")
                if not args.direct:
                    path, names = setup(folder, int(cycles))
                print(f"cycles={int(cycles)}, in-memory grid offsets={int(index)} B", file=sys.stderr)
                for file in sorted(folder.iterdir()):
                    print(file.name, file.stat().st_size, file=sys.stderr)
                if args.direct:
                    measure(proc, None, [], source, args.runs, args.seed, args.repeat)
                else:
                    with PreparedReader(path) as db:
                        measure(proc, db, names, source, args.runs, args.seed, args.repeat)
            finally:
                proc.stdin.close()
        if proc.returncode:
            raise RuntimeError(f"Grid reader exited with {proc.returncode}")


if __name__ == "__main__":
    main()
