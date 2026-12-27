"""Stop only our own client immediately after a successful durable call."""
import argparse
import csv
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from time import perf_counter_ns

from engines import Chunk, SQL
from trial import Trial
from workload import Model, ROWS, check, corrections, load

EXIT_AFTER_ACK = 73
EMBEDDED = ("fixed", "adaptive", "duckdb", "sqlite")


def adapter(a, engine, folder):
    if engine in ("fixed", "adaptive"):
        return Chunk(engine, folder, a.library)
    return SQL(engine, folder, None)


def operations(a, seed, prefix):
    base = load(a.data / "4-base.csv")
    model = Model(base)
    update = next(corrections(model, 1, 64, seed, len(base)))
    updated = {r[0] for r in update}
    delete = [r for r in base[:128] if r[0] not in updated][:64]
    append = load(a.data / "4-stream.csv")[:256]
    return model, [("update", update), ("delete", delete), ("append", append)][:prefix]


def child(a):
    a.child.mkdir()
    db = adapter(a, a.engine, a.child)
    _, changes = operations(a, a.seed, a.prefix)
    db.open(True)
    db.load(a.data / "4-base.csv")
    db.maintain(True)
    for op, batch in changes:
        db.write(op, batch)
    # No close, Python finalizers, Rust drops, or requested checkpoint.
    os._exit(EXIT_AFTER_ACK)


def recover(a, engine, seed, prefix):
    model, changes = operations(a, seed, prefix)
    for item in changes:
        model.apply(*item)
    with tempfile.TemporaryDirectory(dir=a.work) as temp:
        path = Path(temp) / "test"
        result = subprocess.run([sys.executable, __file__, "--work", str(a.work),
                                 "--library", str(a.library), "--data", str(a.data),
                                 "--engine", engine, "--child", str(path),
                                 "--seed", str(seed), "--prefix", str(prefix)],
                                env=dict(os.environ, RAYON_NUM_THREADS="2"), timeout=90)
        check(result.returncode == EXIT_AFTER_ACK, "client did not reach expected exit")
        db = adapter(a, engine, path)
        trial = Trial(db, a.data, 4, seed, True)
        trial.model = model
        start = perf_counter_ns()
        db.open(False)
        open_ms = (perf_counter_ns() - start) / 1e6
        trial.audit("recovered")
        db.maintain()
        db.close()
        db.open(False)
        trial.audit("settled")
        db.close()
        return dict(engine=engine, seed=seed, last_call=changes[-1][0],
                    exit=result.returncode, open_ms=round(open_ms, 6), rows=len(model.rows),
                    total=model.total, matching_audits=len(trial.audits))


def verify(output):
    with output.open() as f:
        rows = list(csv.DictReader(f))
    expected = {"update": 4 * ROWS, "delete": 4 * ROWS - 64, "append": 4 * ROWS + 192}
    cases = {(engine, seed, op) for engine in EMBEDDED for seed in range(17, 20) for op in expected}
    totals = {}
    for r in rows:
        op, seed = r["last_call"], int(r["seed"])
        cases.remove((r["engine"], seed, op))
        check(int(r["rows"]) == expected[op] and int(r["exit"]) == EXIT_AFTER_ACK, r)
        check(int(r["matching_audits"]) == 2, "missing post-reopen check")
        check(totals.setdefault((op, seed), r["total"]) == r["total"], "disagreement on recovery")
    check(not cases, "missing cases")
    print(len(rows), "verified abrupt exits")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("work", "library", "data"):
        parser.add_argument("--" + name, type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--verify", type=Path)
    parser.add_argument("--child", type=Path)
    parser.add_argument("--engine", choices=EMBEDDED)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--prefix", type=int, choices=(1, 2, 3))
    a = parser.parse_args()
    if a.verify:
        verify(a.verify)
        return
    check(a.data and a.library and a.work, "missing paths")
    if a.child:
        child(a)
    check(a.output and not a.output.exists(), "supply a new --output CSV")
    results = []
    for seed in range(3):
        for prefix in (1, 2, 3):
            for engine in EMBEDDED[seed:] + EMBEDDED[:seed]:
                results.append(recover(a, engine, seed + 17, prefix))
            print("Pass", seed + 1, results[-1]["last_call"], flush=True)
    with a.output.open("x", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=results[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(results)
    verify(a.output)


if __name__ == "__main__":
    main()
