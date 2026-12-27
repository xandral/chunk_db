"""Embedded alarm workload. Same arrival trace, with three correction policies."""
import argparse
import csv
import gzip
import hashlib
import json
import os
import random
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from itertools import chain
from pathlib import Path
from time import perf_counter_ns as clock

from engines import Chunk, SQL
from summarize import latency, rows_to_csv
from trial import NS, Trial, connection, run_schedule, verify_interleaving
from workload import Model, check, load, query, sha, stream_batches

ENGINES = ["fixed", "duckdb", "sqlite", "adaptive", "sqlite_sync"]
MODES = ["ingest", "immediate", "grouped"]
HERE = Path(__file__).parent.resolve()


class SQLiteSync(SQL):
    """macOS control. Keep WAL and synchronous=FULL, enable fullfsync."""
    def _connect(self, create=False):
        db = super()._connect(create)
        db.execute("PRAGMA fullfsync=ON")
        check(db.execute("PRAGMA fullfsync").fetchone()[0] == 1, "fullfsync unavailable")
        return db


def plans(tail, ticks, seconds, mode):
    chunks = stream_batches(tail, seconds)
    appends = [(i * NS // 10, ("append", b)) for i, b in enumerate(chunks)]
    edits = [(i * NS // 10 + NS // 20, [(k, s, t, v + 1) for k, s, t, v in b[:8]])
             for i, b in enumerate(chunks) if i % 5 == 2]
    arrivals = {}
    if mode != "ingest":
        width = 1 if mode == "immediate" else 10
        for first in range(0, len(edits), width):
            batch = edits[first:first + width]
            due = batch[-1][0]
            arrivals[due] = [t for t, _ in batch]
            appends.append((due, ("update", list(chain.from_iterable(b for _, b in batch)))))
    rng = random.Random(901)
    reads = []
    kinds = ["rows10", "single10", "rows1", "sum10"]
    for i in range(40 * seconds):
        if i % len(kinds) == 0:
            rng.shuffle(kinds)
        due = (i * NS + NS // 2) // 40 + rng.randrange(-8_000_000, 8_000_001)
        extra = (due // (NS // 10) + 1) * 10
        reads.append((due, query(kinds[i % len(kinds)], ticks, rng, True, extra)))
    return sorted(appends), reads, arrivals


def execute(a, folder):
    if a.engine in ("fixed", "adaptive"):
        engine = Chunk(a.engine, folder, a.library)
    elif a.engine == "sqlite_sync":
        engine = SQLiteSync("sqlite", folder, None)
    else:
        engine = SQL(a.engine, folder, None)
    trial = Trial(engine, a.data, 24, 1, False)
    engine.open(True)
    engine.load(trial.data)
    engine.maintain(True)
    engine.close()
    engine.open(False)
    trial.model = Model(load(trial.data))
    trial.audit("before")
    trial.space_at("live", "initial")
    ws, rs, arrivals = plans(trial.tail, trial.ticks, a.seconds, a.mode)
    with connection(engine) as reader, ThreadPoolExecutor(max_workers=2) as pool:
        origin = clock() + 50_000_000
        writes = pool.submit(run_schedule, ws, origin, lambda item: engine.write(*item))
        reads = pool.submit(run_schedule, rs, origin, lambda q: engine.read(reader, q))
        w, r = writes.result(), reads.result()
    check(len(r) == len(rs) and len(w) == len(ws), "dropped requests")
    overlaps = verify_interleaving(trial.model, w, r)
    trial.space_at("live", "pending")
    trial.audit("pending")
    start = clock()
    engine.maintain()
    maintenance = clock() - start
    trial.space_at("live", "settled")
    engine.close()
    engine.open(False)
    trial.audit("reopened")
    engine.close()
    log = []
    for due, start, end, (op, batch), _ in w:
        log.append(["writer", op, len(batch), due, start, end, -1])
        if op == "update":
            for original_due in arrivals[due]:
                # Derived observations, not extra operations. Includes batching wait.
                log.append(["correction", "ack", 8, original_due, start, end, -1])
    for due, start, end, q, (value, opened) in r:
        log.append(["reader", q.name, len(value) if q.rows else 1, due, start, end, opened])
    info = dict(mode=a.mode, engine=a.engine, version=engine.version, seconds=a.seconds,
                overlaps=overlaps, maintenance_ns=maintenance, audits=trial.audits, space=trial.space,
                plan=hashlib.sha256(repr((ws, rs)).encode()).hexdigest())
    with (a.output / f"{a.engine}-{a.mode}.json").open("x") as f:
        json.dump([info, log], f)


def tabulate(meta, events):
    ref = {}
    records = []
    check({(t["engine"], t["mode"]) for t in meta["trials"]} ==
          {(e, m) for e in ENGINES for m in MODES}, "missing live trials")
    check(len(meta["trials"]) == len(MODES) * len(ENGINES), "duplicate trials")
    for stage in meta["trials"]:
        mode, engine, seconds = stage["mode"], stage["engine"], stage["seconds"]
        audits = stage["audits"]
        check(audits[1]["total"] == audits[2]["total"] and
              audits[1]["rows"] == audits[2]["rows"] == audits[0]["rows"] + 728 * seconds, "audit")
        expected = (stage["plan"], audits)
        check(ref.setdefault(mode, expected) == expected, "different workload")
        log = [r for r in events if r["engine"] == engine and r["mode"] == mode]
        requests = [r for r in log if r["client"] != "correction"]
        check(all(0 <= r["due_ns"] <= r["start_ns"] <= r["end_ns"] for r in log), "invalid time")
        check(sum(r["client"] == "reader" for r in log) == 40 * seconds, "reader count")
        check(sum(r["rows"] for r in log if r["op"] == "append") == 728 * seconds, "append count")
        n = 0 if mode == "ingest" else 16 * seconds
        for op in ("update", "ack"):
            check(sum(r["rows"] for r in log if r["op"] == op) == n, "correction count")
        for client, op in [("reader", "all"), ("reader", "rows10"), ("reader", "rows1"),
                           ("reader", "sum10"), ("reader", "single10"), ("writer", "append"),
                           ("writer", "update"), ("correction", "ack")]:
            group = [r for r in log if r["client"] == client and (op == "all" or r["op"] == op)]
            if group:
                records.append(dict(engine=engine, mode=mode, client=client, op=op, **latency(group)))
        check(len(requests) == seconds * 50 + {"ingest": 0, "immediate": 2 * seconds,
                                               "grouped": seconds // 5}[mode], "missing samples")
    if set(ref) == set(MODES):
        delta = 16 * meta["trials"][0]["seconds"]
        check(ref["immediate"][1] == ref["grouped"][1], "different final states")
        check(ref["ingest"][1][-1]["total"] + delta == ref["grouped"][1][-1]["total"], "bad edits")
    return rows_to_csv(records)


def package(raw, out):
    out.mkdir(parents=True)
    metadata = dict(trials=[])
    events = []
    for path in sorted(raw.glob("*.json")):
        trial, data = json.loads(path.read_text())
        metadata["trials"].append(trial)
        for client, op, rows, due, start, end, capture in data:
            events.append(dict(engine=trial["engine"], mode=trial["mode"], client=client, op=op,
                               rows=rows, due_ns=due, start_ns=start, end_ns=end, capture_ns=capture))
    metadata["sources"] = {name: sha(HERE / name) for name in
                           ["live.py", "workload.py", "engines.py", "trial.py", "chunk.rs", "summarize.py"]}
    (out / "esecuzioni.json").write_text(json.dumps(metadata, indent=2) + "\n")
    with gzip.GzipFile(filename=out / "richieste.csv.gz", mode="xb", mtime=0) as f:
        f.write(rows_to_csv(events).encode())
    (out / "latenze.csv").write_text(tabulate(metadata, events))
    (out / "SHA256SUMS").write_text(checksums(out))


def checksums(out):
    return "".join(f"{sha(out / name)}  {name}\n"
                   for name in ("esecuzioni.json", "richieste.csv.gz", "latenze.csv"))


def verify(out):
    check((out / "SHA256SUMS").read_text() == checksums(out), "changed files")
    metadata = json.loads((out / "esecuzioni.json").read_text())
    with gzip.open(out / "richieste.csv.gz", "rt", encoding="utf-8", newline="") as f:
        events = list(csv.DictReader(f))
    for row in events:
        for key in ["rows", "due_ns", "start_ns", "end_ns", "capture_ns"]:
            row[key] = int(row[key])
    check(tabulate(metadata, events) == (out / "latenze.csv").read_text(), "different summaries")
    print("Verified", len(metadata["trials"]), "live trials,",
          sum(r["client"] != "correction" for r in events), "requests")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--work", type=Path)
    parser.add_argument("--data", type=Path)
    parser.add_argument("--library", type=Path)
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--resume", type=Path, help="directory with completed per-trial logs")
    parser.add_argument("--engine", choices=ENGINES)
    parser.add_argument("--mode", choices=MODES)
    a = parser.parse_args()
    if a.verify:
        verify(a.output)
        return
    check(a.work and a.data and a.library and a.library.is_file(), "missing input or library")
    check(5 <= a.seconds <= 60 and a.seconds % 5 == 0, "use a multiple of 5s up to 60s")
    if a.engine:
        check(a.mode is not None, "missing mode")
        with tempfile.TemporaryDirectory(dir=a.work) as temp:
            execute(a, Path(temp))
        return
    raw = a.resume or Path(tempfile.mkdtemp(dir=a.work, prefix="alarm-"))
    print("Work logs", raw, flush=True)
    env = dict(os.environ, RAYON_NUM_THREADS="2", OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1")
    for i, mode in enumerate(MODES):
        for engine in ENGINES[i:] + ENGINES[:i]:
            if a.resume and (raw / f"{engine}-{mode}.json").exists():
                continue
            print(mode, engine, flush=True)
            subprocess.run([sys.executable, __file__, "--work", str(a.work), "--data", str(a.data),
                            "--library", str(a.library), "--engine", engine, "--mode", mode,
                            "--output", str(raw), "--seconds", str(a.seconds)], env=env, check=True)
    package(raw, a.output)
    verify(a.output)


if __name__ == "__main__":
    main()
