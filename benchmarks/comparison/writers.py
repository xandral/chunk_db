"""One vs four closed-loop embedded writers, each transfer must conserve SUM."""
import argparse
import copy
import csv
import gzip
import os
import random
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from time import perf_counter_ns as clock

from live import ENGINES, SQLiteSync
from recovery import adapter
from summarize import rank, rows_to_csv
from trial import Trial, connection
from workload import Model, Query, ROWS, check, load

CALLS = 256


def transfer(row, delta):
    key, sensor, tick, value = row
    return key, sensor, tick, value + delta


def test(a, folder, kind, clients, seed):
    db = SQLiteSync("sqlite", folder, None) if kind == "sqlite_sync" else adapter(a, kind, folder)
    trial = Trial(db, a.data, 4, seed, False)
    db.open(True)
    db.load(trial.data)
    db.maintain(True)
    db.close()
    db.open(False)
    trial.model = Model(load(trial.data))
    trial.audit("initial")
    rows = trial.model.rows
    rng = random.Random(seed)
    # Every transfer spans the first and last minute. No two share a row.
    pairs = list(zip(rng.sample(range(ROWS), CALLS),
                     rng.sample(range(len(rows) - ROWS, len(rows)), CALLS)))
    changes = [[transfer(rows[i], 1), transfer(rows[j], -1)] for i, j in pairs]
    barrier = threading.Barrier(clients + 1, timeout=20)
    stop = threading.Event()

    def write(worker, local):
        result = []
        barrier.wait()
        for i in range(worker, CALLS, clients):
            start = clock()
            local.write("update", changes[i])
            result.append((i, worker, start, clock()))
        return result

    def scan(reader):
        result = []
        q = Query("full")
        barrier.wait()
        while not stop.is_set() or not result:
            start = clock()
            total, _ = db.read(reader, q)
            result.append((-1, -1, start, clock()))
            check(total == trial.model.total, (kind, "partial transfer", total))
        return result

    with ExitStack() as stack:
        reader = stack.enter_context(connection(db))
        handles = [copy.copy(db) for _ in range(clients)]
        for local in handles:
            local.conn = stack.enter_context(connection(db))
        with ThreadPoolExecutor(max_workers=clients + 1) as pool:
            scan_task = pool.submit(scan, reader)
            jobs = [pool.submit(write, i, local) for i, local in enumerate(handles)]
            try:
                calls = [event for task in jobs for event in task.result()]
            finally:
                stop.set()
            reads = scan_task.result()

    check(sorted(c[0] for c in calls) == list(range(CALLS)), "missing transfer")
    for (i, j), (left, right) in zip(pairs, changes):
        rows[i], rows[j] = left, right
    db.close()
    db.open(False)
    trial.audit("reopened")
    db.close()
    origin = min(r[2] for r in calls + reads)
    return [dict(engine=kind, writers=clients, seed=seed, tx=i, client=w,
                 start_ns=s - origin, end_ns=e - origin) for i, w, s, e in calls + reads]


def summarize(events):
    summary = []
    for kind in ENGINES:
        for seed in range(3):
            for clients in (1, 4):
                data = [x for x in events if (x["engine"], x["seed"], x["writers"]) == (kind, seed, clients)]
                calls = [x for x in data if x["tx"] >= 0]
                reads = [x for x in data if x["tx"] < 0]
                check(sorted(c["tx"] for c in calls) == list(range(CALLS)) and reads, "missing calls")
                first = min(x["start_ns"] for x in calls)
                last = max(x["end_ns"] for x in calls)
                elapsed = (last - first) / 1e9
                concurrent = sum(any(w["start_ns"] < r["end_ns"] and w["end_ns"] > r["start_ns"]
                                     for w in calls) for r in reads)
                durations = [(w["end_ns"] - w["start_ns"]) / 1e6 for w in calls]
                summary.append(dict(engine=kind, seed=seed, writers=clients, transfers=CALLS,
                                    seconds=elapsed, tx_s=CALLS / elapsed, scans=len(reads),
                                    overlapping_scans=concurrent,
                                    write50_ms=rank(durations, 50), write95_ms=rank(durations, 95),
                                    write99_ms=rank(durations, 99),
                                    scan_max_ms=max(r["end_ns"] - r["start_ns"] for r in reads) / 1e6))
    return rows_to_csv(summary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("work", "library", "data", "output"):
        parser.add_argument("--" + name, type=Path, required=name == "output")
    parser.add_argument("--verify", action="store_true")
    a = parser.parse_args()
    log = a.output / "scrittori.csv.gz"
    stats = a.output / "scrittori.csv"
    if a.verify:
        with gzip.open(log, "rt", encoding="utf-8", newline="") as f:
            events = list(csv.DictReader(f))
        for row in events:
            for key in ("seed", "writers", "tx", "client", "start_ns", "end_ns"):
                row[key] = int(row[key])
        check(summarize(events) == stats.read_text(), "incorrect contention summary")
        print(len(events), "verified writer and scan events")
        return
    check(a.data and a.work and a.library, "missing paths")
    check(not log.exists() and not stats.exists(), "use a new output location")
    os.environ["RAYON_NUM_THREADS"] = "2"
    events = []
    for seed in range(3):
        for engine in ENGINES[seed:] + ENGINES[:seed]:
            print(seed, engine, flush=True)
            for writers in ((1, 4) if (seed + ENGINES.index(engine)) % 2 == 0 else (4, 1)):
                with tempfile.TemporaryDirectory(dir=a.work) as folder:
                    events.extend(test(a, Path(folder), engine, writers, seed))
    a.output.mkdir(exist_ok=True, parents=True)
    stats.write_text(summarize(events))
    with gzip.GzipFile(filename=log, mode="xb", mtime=0) as f:
        f.write(rows_to_csv(events).encode())


if __name__ == "__main__":
    main()
