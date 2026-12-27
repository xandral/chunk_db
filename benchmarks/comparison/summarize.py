"""Pack trial logs, validate the trace, and rebuild the comparison tables."""
import argparse
import csv
import gzip
import io
import json
import math
import statistics
from collections import defaultdict
from pathlib import Path

from workload import ROWS, check, sha

META = "esecuzioni.json"
EVENTS = "richieste.csv.gz"
NS = 1_000_000_000
MS = 1_000_000
MIXED = ("control", "normal", "dual", "stress", "burst", "stream")
COUNTS = dict(control=0, normal=10, dual=10, stress=60, burst=120, stream=12)


def pack(raw, out):
    manifest = json.loads((raw / "manifest.json").read_text())
    check("end" in manifest, "unfinished run")
    out.mkdir(parents=True)
    records = {}
    with gzip.GzipFile(filename=out / EVENTS, mode="xb", mtime=0) as compressed, \
            io.TextIOWrapper(compressed, encoding="utf-8", newline="") as log:
        for i, t in enumerate(manifest["trials"]):
            trial = t["id"]
            records[trial] = json.loads((raw / f"{trial}.json").read_text())
            with (raw / f"{trial}.csv").open() as f:
                columns = next(f)
                if i == 0:
                    log.write("trial," + columns)
                for line in f:
                    log.write(trial + "," + line)
    (out / META).write_text(json.dumps(dict(manifest=manifest, trials=records), indent=2) + "\n")


def unpack(out):
    archive = json.loads((out / META).read_text())
    logs = defaultdict(list)
    with gzip.open(out / EVENTS, "rt", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            trial = row.pop("trial")
            for key in ("index", "rows", "due_ns", "start_ns", "end_ns", "capture_ns"):
                row[key] = int(row[key])
            logs[trial].append(row)
    return archive["manifest"], archive["trials"], logs


def test_trace(manifest, trials, logs):
    expected = {f"{s}-{i+1}-{e}" for s in manifest["sizes"]
                for i in range(manifest["rounds"]) for e in manifest["engines"]}
    check(expected == trials.keys() == logs.keys(), "missing or extra trial")
    signatures = {}
    for trial, meta in trials.items():
        cycles, i, engine = trial.split("-")
        base_rows = int(cycles) * ROWS
        check(engine == meta["engine"], trial)
        audits = {a["phase"]: a for a in meta["audits"]}
        check(list(audits) == ["loaded", "serial1", "serial64", "normal", "dual", "pending",
                               "stress", "burst", "stream", "delete", "append", "final"], trial)
        check(audits["loaded"]["rows"] == base_rows, "bad base size")
        check(audits["stream"]["rows"] == base_rows + 728 * (1 if manifest["smoke"] else 3), trial)
        check(audits["final"]["rows"] == base_rows + (1024 if manifest["smoke"] else 8192), trial)
        check(audits["pending"]["total"] == audits["stress"]["total"], "recovery")
        check(audits["append"]["total"] == audits["final"]["total"], "final reopen")
        trace, last = [], {}
        for row in logs[trial]:
            start, end = row["start_ns"], row["end_ns"]
            check(0 <= start <= end and 0 <= row["due_ns"] <= end, "invalid clock")
            check(-1 <= row["capture_ns"] <= end - start, "invalid snapshot time")
            key = row["phase"], row["client"]
            if row["phase"] in MIXED:
                prev = last.get(key, (-1, -1))
                check(row["index"] == prev[0] + 1 and start >= prev[1], "reordering")
                last[key] = row["index"], end
            trace.append((key, row["op"], row["index"], row["due_ns"]))
        check([s["phase"] for s in meta["series"]] == list(MIXED), "incomplete mix")
        for stage in meta["series"]:
            phase = stage["phase"]
            events = [r for r in logs[trial] if r["phase"] == phase]
            writes = [r for r in events if r["client"] == "writer"]
            reads = [r for r in events if r["client"].startswith("reader")]
            seconds = stage["seconds"]
            check(len(writes) == stage["writes"] == COUNTS[phase] * seconds, (trial, phase))
            check(len(reads) == stage["reads"] == (80 if phase == "dual" else 40) * seconds, phase)
            check(max(r["end_ns"] for r in events) == stage["end_ns"], "wrong duration")
            overlaps = sum(any(w["start_ns"] < r["end_ns"] and w["end_ns"] > r["start_ns"]
                               for w in writes) for r in reads)
            check(overlaps == stage["overlaps"], (trial, phase, "overlap count"))
        signature = (trace, audits, [s["plan"] for s in meta["series"]])
        check(signatures.setdefault((cycles, i), signature) == signature, f"unmatched trial {trial}")


def rows_to_csv(rows):
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow({k: round(v, 6) if isinstance(v, float) else v for k, v in row.items()})
    return out.getvalue()


def rank(values, p):
    s = sorted(values)
    return s[math.ceil(p * len(s) / 100) - 1]


def latency(group):
    # Nearest-rank percentiles. Response = FIFO delay + client service.
    response = [(r["end_ns"] - r["due_ns"]) / MS for r in group]
    queue = [(r["start_ns"] - r["due_ns"]) / MS for r in group]
    service = [(r["end_ns"] - r["start_ns"]) / MS for r in group]
    capture = [r["capture_ns"] / MS for r in group if r["capture_ns"] >= 0]
    return dict(n=len(group), p50_ms=rank(response, 50), p95_ms=rank(response, 95),
                p99_ms=rank(response, 99) if len(group) >= 100 else None, max_ms=max(response),
                queue95_ms=rank(queue, 95), service50_ms=rank(service, 50), service95_ms=rank(service, 95),
                capture95_ms=rank(capture, 95) if capture else None,
                over25_pct=100 * sum(v > 25 for v in response) / len(response),
                over100_pct=100 * sum(v > 100 for v in response) / len(response))


def tables(manifest, trials, logs):
    test_trace(manifest, trials, logs)
    by_op, by_run = defaultdict(list), defaultdict(list)
    capacity, costs = [], []
    for trial, meta in trials.items():
        cycles, i, engine = trial.split("-")
        size = int(cycles) * ROWS
        ident = dict(rows=size, engine=engine, trial=int(i))
        events = logs[trial]
        for r in events:
            phase, op = r["phase"], r["op"]
            client = "reader" if r["client"].startswith("reader") else r["client"]
            for name in ([op, "all"] if phase in MIXED else [op]):
                key = (size, engine, phase, client, name)
                by_op[key].append(r)
                by_run[key + (i,)].append(r)

        for s in meta["series"]:
            items = [r for r in events if r["phase"] == s["phase"]]
            for client in ("reader", "writer"):
                matched = [r for r in items if r["client"].startswith(client)]
                if not matched:
                    continue
                count = len(matched)
                duration = max(r["end_ns"] for r in matched) / NS
                last = max(s["seconds"], duration)
                capacity.append(dict(**ident, phase=s["phase"], client=client, n=count,
                                     rate=count / s["seconds"], rate_with_drain=count / last,
                                     done_by_end=sum(r["end_ns"] <= s["seconds"] * NS for r in matched),
                                     drain_ms=1000 * (last - s["seconds"]),
                                     overlaps=s["overlaps"] if client == "reader" else None,
                                     **{k: v for k, v in latency(matched).items() if k != "n"}))
        space = {(x["phase"], x["when"]): x for x in meta["space"]}

        def time_ms(phase, op):
            return sum(r["end_ns"] - r["start_ns"] for r in events
                       if (r["phase"], r["op"]) == (phase, op)) / MS

        def footprint(phase, when="settled", key="bytes"):
            return space[(phase, when)].get(key)

        load = time_ms("load", "create") + time_ms("load", "import")
        load_ready = load + time_ms("load", "maintenance")
        costs.append(dict(**ident, load_ms=load, ready_ms=load_ready, ready_rows_s=size / (load_ready / 1000),
                          initial_bytes=footprint("load"), initial_chunks=footprint("load", key="chunks"),
                          peak_sampled_bytes=max(x["bytes"] for x in space.values()),
                          final_bytes=footprint("final", "reopened"),
                          pending_wal_bytes=footprint("stress", "pending", "wal_bytes"),
                          client_maxrss=meta["client_maxrss"],
                          **{phase + "_open_ms": time_ms(phase, "open") for phase in ("loaded", "pending", "final")},
                          **{phase + "_sum_ms": time_ms(phase, "full") for phase in ("loaded", "pending", "final")},
                          **{phase + "_maintenance_ms": time_ms(phase, "maintenance")
                             for phase in ("serial1", "serial64", "normal", "dual", "stress",
                                           "burst", "stream", "append", "delete")}))
    quantiles = []
    for key, group in sorted(by_op.items()):
        size, engine, phase, client, op = key
        p95 = [latency(by_run[key + (str(i + 1),)])["p95_ms"] for i in range(manifest["rounds"])]
        quantiles.append(dict(rows=size, engine=engine, phase=phase, client=client, op=op,
                              **latency(group), trial95_min_ms=min(p95),
                              trial95_median_ms=statistics.median(p95), trial95_max_ms=max(p95)))
    return {"latenze.csv": quantiles, "carico.csv": capacity, "costi.csv": costs}


def summarize(out, verify=False):
    manifest, trials, logs = unpack(out)
    derived = tables(manifest, trials, logs)
    for name, rows in derived.items():
        body = rows_to_csv(rows)
        if verify:
            check((out / name).read_text() == body, f"mismatch in {name}")
        else:
            (out / name).write_text(body)
    sums = "".join(f"{sha(out / name)}  {name}\n" for name in [META, EVENTS, *derived])
    if verify:
        check((out / "SHA256SUMS").read_text() == sums, "changed files")
    else:
        (out / "SHA256SUMS").write_text(sums)
    print(f"{len(trials)} trials, {sum(map(len, logs.values()))} events, "
          f"{sum(len(t['audits']) for t in trials.values())} full audits")
    for s in MIXED:
        rows = [r for r in derived["carico.csv"] if r["phase"] == s]
        print(s, "reads", sum(r["n"] for r in rows if r["client"] == "reader"),
              "overlaps", sum(r["overlaps"] or 0 for r in rows),
              "writes", sum(r["n"] for r in rows if r["client"] == "writer"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--pack", type=Path, help="directory generated by run.py run")
    args = parser.parse_args()
    if args.pack:
        pack(args.pack, args.out)
    summarize(args.out, not args.pack)
