"""One process per trial. All engines share this scheduler and reference checker."""
import csv
import hashlib
import json
import random
import resource
import sys
import tempfile
import time
from bisect import bisect_left, bisect_right
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from time import perf_counter_ns as clock

from engines import Chunk, SQL
from workload import Model, Query, ROWS, TICKS, check, corrections, load, query, stream_batches

NS = 1_000_000_000
READ_HZ = 40
MIX = ["rows1", "full", "single10", "rows10", "sum10"]
CLEAN = MIX + ["key", "sum60", "channel"]
HEADER = "phase,client,op,index,rows,due_ns,start_ns,end_ns,capture_ns".split(",")


@contextmanager
def connection(engine):
    reader = engine.new_reader()
    try:
        yield reader
    finally:
        if reader is not None:
            reader.close()


def run_schedule(plan, origin, call):
    """One FIFO per client. Late requests stay queued and are never dropped."""
    log = []
    for due, item in plan:
        remain = origin + due - clock()
        if remain > 0:
            time.sleep(remain / NS)
        start = clock() - origin
        answer = call(item)
        log.append((due, start, clock() - origin, item, answer))
    return log


def verify_interleaving(model, writes, reads):
    # A query may see only a prefix containing all transactions acknowledged
    # before its invocation, and none invoked after it returned.
    starts = [w[1] for w in writes]
    ends = [w[2] for w in writes]
    possible = [[] for _ in range(len(writes) + 1)]
    for _, start, end, q, (actual, _) in reads:
        if q.rows:
            actual.sort()
        first, last = bisect_right(ends, start), bisect_left(starts, end)
        check(first <= last, (first, last))
        possible[first].append((last, q, actual))
    # Apply the same committed changes to the independent Python model.
    for i, candidates in enumerate(possible):
        for last, q, actual in candidates:
            if model.read(q) != actual:
                check(i < last, f"no matching committed version for {q} at prefix {i}")
                possible[i + 1].append((last, q, actual))
        if i < len(writes):
            model.apply(*writes[i][3])
    return sum(bisect_right(ends, start) < bisect_left(starts, end)
               for _, start, end, *_ in reads)


class Trial:
    def __init__(self, engine, data, cycles, trial, smoke):
        self.db = engine
        self.ticks = cycles * TICKS
        self.seed = 42000 + trial
        self.smoke = smoke
        self.seconds = 1 if smoke else 3
        self.events = []
        self.space = []
        self.series = []
        self.audits = []
        self.data = data / f"{cycles}-base.csv"
        self.tail = load(data / f"{cycles}-stream.csv")
        self.base_count = cycles * ROWS

    def event(self, phase, client, op, index, rows, elapsed, capture=-1):
        self.events.append([phase, client, op, index, rows, 0, 0, elapsed, capture])

    def timed(self, phase, op, fn, n=0):
        start = clock()
        fn()
        self.event(phase, "admin", op, 0, n, clock() - start)

    def space_at(self, phase, when):
        self.space.append(dict(phase=phase, when=when, **self.db.stats()))

    def audit(self, name):
        # Exhaustive equality, including identities, keys, values and multiplicity.
        n = 0
        for tick in range(0, self.ticks + TICKS, TICKS):
            q = Query("audit", lo=tick, hi=tick + TICKS, rows=True)
            rows, _ = self.db.read(self.db.conn, q)
            check(sorted(rows) == self.model.read(q), (name, tick, "row mismatch"))
            n += len(rows)
        check(n == len(self.model.rows), (name, n))
        total, _ = self.db.read(self.db.conn, Query("full"))
        check(total == self.model.total, (name, "sum mismatch"))
        self.audits.append(dict(phase=name, rows=n, total=total))

    def observe(self, phase, q, i, timed=True):
        start = clock()
        actual, capture = self.db.read(self.db.conn, q)
        elapsed = clock() - start
        if q.rows:
            actual.sort()
        check(self.model.read(q) == actual, (phase, q, "incorrect result"))
        if timed:
            self.event(phase, "reader", q.name, i, len(actual) if q.rows else 1, elapsed, capture)

    def reopen(self, phase):
        self.timed(phase, "close", self.db.close)
        self.timed(phase, "open", lambda: self.db.open(False))
        self.observe(phase, Query("full"), 0)
        self.audit(phase)

    def settle(self, phase):
        self.space_at(phase, "dirty")
        for i in range(2 if self.smoke else 5):
            self.observe("dirty_" + phase, Query("full"), i)
        self.timed(phase, "maintenance", self.db.maintain)
        self.space_at(phase, "settled")
        self.audit(phase)

    def baseline(self):
        rng = random.Random(self.seed)
        for i in range(-2, 4 if self.smoke else 30):
            names = CLEAN.copy()
            rng.shuffle(names)
            for name in names:
                self.observe("clean", query(name, self.ticks, rng), i, i >= 0)

    def serial(self, phase, op, batches):
        for i, batch in enumerate(batches):
            start = clock()
            self.db.write(op, batch)
            self.event(phase, "writer", op, i, len(batch), clock() - start)
            if op != "delete":
                key, _, _, v = batch[-1]
                start = clock()
                value, capture = self.db.read(self.db.conn, Query("key", key=key))
                self.event(phase, "reader", "key", i, 1, clock() - start, capture)
                check(value == v, (phase, i, key, v, value))
            self.model.apply(op, batch)

    def plans(self, phase):
        seconds = self.seconds
        writer = []
        is_stream = phase == "stream"
        if is_stream:
            for i, batch in enumerate(stream_batches(self.tail, seconds)):
                writer.append((i * NS // 10, ("append", batch)))
            batches = corrections(self.model, 2 * seconds, 8, self.seed + 8, self.base_count)
            for i, batch in enumerate(batches):
                writer.append((i * NS // 2 + NS // 4, ("update", batch)))
            writer.sort()
        elif phase != "control":
            rate = {"stress": 60, "burst": 120}.get(phase, 10)
            batches = corrections(self.model, rate * seconds, 64, self.seed + 6, self.base_count)
            writer = [(i * NS // rate, ("update", b)) for i, b in enumerate(batches)]
        readers = []
        for j in range(2 if phase == "dual" else 1):
            rng = random.Random(self.seed + j)
            schedule = []
            for i in range(READ_HZ * seconds):
                # Vary alignment to avoid repeatedly hitting the same part of a commit.
                due = (i * NS + NS // 2) // READ_HZ + rng.randrange(-8_000_000, 8_000_001)
                extra = (due // (NS // 10) + 1) * 10 if is_stream else 0
                q = query(MIX[(i + j + self.seed) % len(MIX)], self.ticks, rng, True, extra)
                schedule.append((due, q))
            readers.append(schedule)
        return writer, readers

    def mixed(self, phase):
        writes, reads = self.plans(phase)
        frozen = Query("pinned", lo=self.ticks - 1000, hi=self.ticks + 100 * self.seconds, rows=True)
        reference = self.model.read(frozen)
        with connection(self.db) as saved, connection(self.db) as rd1, connection(self.db) as rd2:
            self.db.pin(saved)
            try:
                check(sorted(self.db.read(saved, frozen)[0]) == reference, "bad initial snapshot")
                with ThreadPoolExecutor(max_workers=1 + len(reads)) as pool:
                    origin = clock() + 50_000_000
                    w = pool.submit(run_schedule, writes, origin, lambda item: self.db.write(*item))
                    rs = [pool.submit(run_schedule, plan, origin,
                                      lambda q, r=r: self.db.read(r, q))
                          for r, plan in zip((rd1, rd2), reads)]
                    wlog, rlogs = w.result(), [r.result() for r in rs]
                check(sorted(self.db.read(saved, frozen)[0]) == reference, "snapshot changed")
            finally:
                self.db.release(saved)
        all_reads = [event for log in rlogs for event in log]
        overlaps = verify_interleaving(self.model, wlog, all_reads)
        check(sorted(self.db.read(self.db.conn, frozen)[0]) == self.model.read(frozen), "stale window")
        check(len(wlog) == len(writes) and len(all_reads) == sum(map(len, reads)), "dropped job")
        for i, (due, start, end, (op, batch), _) in enumerate(wlog):
            self.events.append([phase, "writer", op, i, len(batch), due, start, end, -1])
        for j, log in enumerate(rlogs):
            for i, (due, start, end, q, (value, capture)) in enumerate(log):
                self.events.append([phase, f"reader{j}", q.name, i,
                                    len(value) if q.rows else 1, due, start, end, capture])
        plan_hash = hashlib.sha256(repr((writes, reads)).encode()).hexdigest()
        self.series.append(dict(phase=phase, seconds=self.seconds, reads=len(all_reads),
                                plan=plan_hash,
                                writes=len(wlog), overlaps=overlaps,
                                end_ns=max(event[2] for event in wlog + all_reads)))

    def run(self):
        self.timed("load", "create", lambda: self.db.open(True))
        self.timed("load", "import", lambda: self.db.load(self.data), self.base_count)
        self.space_at("load", "dirty")
        self.timed("load", "maintenance", lambda: self.db.maintain(True))
        self.space_at("load", "settled")
        self.model = Model(load(self.data))
        check(self.base_count == len(self.model.rows), "bad input")
        self.reopen("loaded")
        self.baseline()
        self.mixed("control")
        for size in (1, 64):
            phase = f"serial{size}"
            n = (8 if size == 1 else 3) if self.smoke else (64 if size == 1 else 24)
            batches = corrections(self.model, n, size, self.seed, self.base_count)
            self.serial(phase, "update", batches)
            self.settle(phase)
        for phase in ["normal", "dual", "stress", "burst", "stream"]:
            self.mixed(phase)
            if phase == "stress":
                self.space_at(phase, "pending")
                self.reopen("pending")
            self.settle(phase)
        tail = self.tail[:self.seconds * 728]
        self.serial("delete", "delete", [tail[i:i+364] for i in range(0, len(tail), 364)])
        self.settle("delete")
        rows = self.tail[:(1024 if self.smoke else 8192)]
        self.serial("append", "append", [rows[i:i+256] for i in range(0, len(rows), 256)])
        self.settle("append")
        self.reopen("final")
        self.space_at("final", "reopened")
        self.db.close()

    def save(self, output):
        mem = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        with output.with_suffix(".csv").open("x", newline="") as f:
            writer = csv.writer(f, lineterminator="\n")
            writer.writerow(HEADER)
            writer.writerows(self.events)
        with output.with_suffix(".json").open("x") as f:
            json.dump(dict(engine=self.db.kind, version=self.db.version, space=self.space,
                           audits=self.audits, series=self.series,
                           client_maxrss=mem if sys.platform == "darwin" else 1024 * mem),
                      f, indent=2)


def worker(args):
    with tempfile.TemporaryDirectory(dir=args.work) as folder:
        folder = Path(folder)
        db = (Chunk(args.engine, folder, args.library) if args.engine in ("fixed", "adaptive")
              else SQL(args.engine, folder, args.socket))
        trial = Trial(db, args.data, args.cycles, args.trial, args.smoke)
        try:
            trial.run()
            trial.save(args.output)
        finally:
            db.cleanup()
