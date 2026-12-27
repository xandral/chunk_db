"""Reproducible client requests and a reference model independent of the DBs."""
import csv
import hashlib
import itertools
import random
import zipfile
from bisect import bisect_left
from dataclasses import dataclass
from pathlib import Path

UCI_SHA = "24128aad2ee45eea7e6b63ebbd9992cdf25d0483a2cebefbfc13bc69079af1f2"
SENSORS = "PS1 PS2 PS3 PS4 PS5 PS6 EPS1 FS1 FS2 TS1 TS2 TS3 TS4 VS1 CE CP SE".split()
STEPS = [1] * 7 + [10] * 2 + [100] * 8
TICKS, ROWS = 6000, 43680
Row = tuple[int, int, int, int]


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def sha(path):
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def prepare(archive: Path, folder: Path):
    """Read the selected UCI cycles only. Preserve every channel's native rate."""
    check(sha(archive) == UCI_SHA, "unexpected hydraulic archive")
    folder.mkdir()
    cycles = list(range(0, 2205, 92))
    signals = {i: [] for i in cycles + [2204]}
    with zipfile.ZipFile(archive) as source:
        for sensor, name in enumerate(SENSORS):
            step = STEPS[sensor]
            with source.open(name + ".txt") as f:
                for i, line in enumerate(f):
                    if i not in signals:
                        continue
                    values = line.split()
                    check(len(values) * step == TICKS, (name, i))
                    for j, value in enumerate(values):
                        raw = float(value) * 1_000_000
                        check(abs(round(raw) - raw) < 0.00001, value)
                        signals[i].append((j * step, sensor, round(raw)))
    for cycle in signals.values():
        cycle.sort()
        check(len(cycle) == ROWS, len(cycle))
    for n, ids in ((4, cycles[::6]), (24, cycles)):
        check(len(ids) == n, ids)
        for label, sequence in (("base", enumerate(ids)), ("stream", [(n, 2204)])):
            path = folder / f"{n}-{label}.csv"
            with path.open("x", newline="") as out:
                rows = csv.writer(out, lineterminator="\n")
                for block, index in sequence:
                    for tick, sensor, value in signals[index]:
                        t = block * TICKS + tick
                        rows.writerow((32 * t + sensor, sensor, t, value))
            print(path.name, sha(path), flush=True)


def load(path):
    with open(path) as f:
        return [tuple(map(int, line.split(","))) for line in f]


@dataclass(frozen=True)
class Query:
    name: str
    key: int = -1
    sensor: int = -1
    lo: int = -1
    hi: int = -1
    rows: bool = False


def query(name, ticks, rng, latest=False, extra=0):
    if name == "full":
        return Query(name)
    if name == "key":
        tick = ticks - 1 - rng.randrange(TICKS if latest else ticks)
        return Query(name, key=32 * tick + rng.randrange(7))
    if name == "channel":
        return Query(name, sensor=rng.randrange(7))
    width = {"rows1": 100, "rows10": 1000, "single10": 1000,
             "sum10": 1000, "sum60": 6000}[name]
    hi = ticks + extra if latest else rng.randint(width, ticks)
    sensor = rng.randrange(7) if name == "single10" else -1
    return Query(name, sensor=sensor, lo=hi - width, hi=hi, rows=name.startswith("rows"))


class Model:
    def __init__(self, base: list[Row]):
        self.rows = base.copy()
        self.total = sum(r[3] for r in base)
        self.sums = [0] * len(SENSORS)
        for r in base:
            self.sums[r[1]] += r[3]

    def read(self, q):
        if q.key >= 0:
            row = self.rows[bisect_left(self.rows, (q.key,))]
            check(row[0] == q.key, q)
            return row[3]
        if q.lo < 0 and not q.rows:
            return self.total if q.sensor < 0 else self.sums[q.sensor]
        rows = self.rows
        if q.lo >= 0:
            rows = rows[bisect_left(rows, (32 * q.lo,)):bisect_left(rows, (32 * q.hi,))]
        if q.sensor >= 0:
            rows = [r for r in rows if r[1] == q.sensor]
        return rows if q.rows else sum(r[3] for r in rows)

    def apply(self, op, batch):
        check(len({r[0] for r in batch}) == len(batch), "duplicate ID in call")
        for r in batch:
            i = bisect_left(self.rows, (r[0],))
            if op == "append":
                check(i == len(self.rows) or self.rows[i][0] != r[0], r)
                self.rows.insert(i, r)
                delta = r[3]
            elif op == "delete":
                check(self.rows.pop(i) == r, r)
                delta = -r[3]
            else:
                check(self.rows[i][:3] == r[:3] and self.rows[i][3] + 1 == r[3], r)
                self.rows[i] = r
                delta = 1
            self.total += delta
            self.sums[r[1]] += delta


def corrections(model, n, size, seed, base_count):
    """Each call changes distinct IDs. 75% of choices hit the last base minute."""
    rng = random.Random(seed)
    changed = {}
    for i in range(n):
        positions = {}
        while len(positions) < size:
            hot = (i * size + len(positions)) % 4
            j = base_count - 1 - rng.randrange(ROWS if hot else base_count)
            positions[j] = None
        batch = []
        for j in positions:
            key, s, t, v = changed.get(j, model.rows[j])
            r = changed[j] = (key, s, t, v + 1)
            batch.append(r)
        yield batch


def stream_batches(data, seconds):
    """Ten durable calls per second. Delay one sample per second by 400 ms."""
    groups = []
    for _, rows in itertools.groupby(data, key=lambda r: r[2] // 10):
        groups.append(list(rows))
        if len(groups) == seconds * 10:
            break
    for i in range(0, len(groups), 10):
        groups[i + 4].append(groups[i].pop())
    check(sum(map(len, groups)) == 728 * seconds, "input is too short")
    return groups
