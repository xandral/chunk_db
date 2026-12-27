"""Generate data or run isolated trials. See benchmarks/comparison/README.md."""
import argparse
import datetime
import json
import os
import platform
import subprocess
import sys
import time
from pathlib import Path

from workload import check, prepare, sha

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
ENGINES = ["postgres", "fixed", "duckdb", "adaptive", "sqlite"]
SIZES = [4, 24]


def run(a):
    check(a.rounds > 0 and len(set(a.engines)) == len(a.engines), "invalid rounds or duplicate engines")
    check(len(set(a.sizes)) == len(a.sizes), "duplicate dataset")
    check("postgres" not in a.engines or a.socket is not None, "pass private --socket directory")
    if set(a.engines) & {"adaptive", "fixed"}:
        check(a.library.is_file(), f"build the comparison example first: {a.library}")
    a.output.mkdir(parents=True)
    env = dict(os.environ, RAYON_NUM_THREADS="2", OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1")
    sources = [ROOT / "Cargo.toml", ROOT / "Cargo.lock", *sorted((ROOT / "src").rglob("*.rs")),
               *(HERE / s for s in ("chunk.rs", "workload.py", "engines.py", "trial.py", "run.py"))]
    metadata = dict(start=datetime.datetime.now().astimezone().isoformat(),
                    python=sys.version, system=platform.platform(), cpu_count=os.cpu_count(),
                    rustc=subprocess.check_output(["rustc", "-V"], text=True).strip(),
                    sources={str(f.relative_to(ROOT)): sha(f) for f in sources},
                    input={p.name: sha(p) for p in sorted(a.data.glob("*.csv"))},
                    library=sha(a.library) if a.library.exists() else None,
                    smoke=a.smoke, rounds=a.rounds, sizes=a.sizes, engines=a.engines, trials=[])
    manifest = a.output / "manifest.json"
    manifest.write_text(json.dumps(metadata, indent=2))
    for k in range(a.rounds):
        for size in (a.sizes if k % 2 == 0 else a.sizes[::-1]):
            offset = (k + (1 if size == 24 else 0)) % len(a.engines)
            for engine in a.engines[offset:] + a.engines[:offset]:
                label = f"{size}-{k + 1}-{engine}"
                cmd = [sys.executable, str(HERE / "run.py"), "worker", "--data", str(a.data),
                       "--library", str(a.library), "--engine", engine, "--cycles", str(size),
                       "--trial", str(k + 1), "--work", str(a.work), "--output", str(a.output / label)]
                if a.smoke:
                    cmd += ["--smoke"]
                if engine == "postgres":
                    cmd += ["--socket", str(a.socket)]
                print(time.strftime("%T"), label, flush=True)
                start = time.monotonic()
                subprocess.run(cmd, check=True, env=env)
                meta = json.loads((a.output / (label + ".json")).read_text())
                signature = [meta["audits"], [s["plan"] for s in meta["series"]]]
                if engine == a.engines[offset]:
                    expected = signature
                check(signature == expected, f"different workload or result in {label}")
                metadata["trials"].append(dict(id=label, elapsed=round(time.monotonic() - start, 3)))
                manifest.write_text(json.dumps(metadata, indent=2))
    check(all(sha(f) == metadata["sources"][str(f.relative_to(ROOT))] for f in sources), "source drift")
    metadata["end"] = datetime.datetime.now().astimezone().isoformat()
    manifest.write_text(json.dumps(metadata, indent=2))
    print("Verified", len(metadata["trials"]), "trials", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    cmd = parser.add_subparsers(dest="action", required=True)
    gen = cmd.add_parser("prepare")
    gen.add_argument("archive", type=Path)
    gen.add_argument("data", type=Path)
    core = argparse.ArgumentParser(add_help=False)
    for name in ("work", "data", "output"):
        core.add_argument("--" + name, type=Path, required=True)
    core.add_argument("--socket", type=Path)
    suffix = "dylib" if sys.platform == "darwin" else "so"
    target = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target"))
    core.add_argument("--library", type=Path, default=target / f"release/examples/libcomparison.{suffix}")
    core.add_argument("--smoke", action="store_true")
    suite = cmd.add_parser("run", parents=[core])
    suite.add_argument("--rounds", type=int, default=5)
    suite.add_argument("--sizes", nargs="+", type=int, choices=SIZES, default=SIZES)
    suite.add_argument("--engines", nargs="+", choices=ENGINES, default=ENGINES)
    child = cmd.add_parser("worker", parents=[core])
    child.add_argument("--engine", choices=ENGINES, required=True)
    child.add_argument("--cycles", type=int, choices=SIZES, required=True)
    child.add_argument("--trial", type=int, required=True)
    a = parser.parse_args()
    if a.action == "prepare":
        prepare(a.archive, a.data)
    elif a.action == "run":
        run(a)
    else:
        from trial import worker
        worker(a)


if __name__ == "__main__":
    main()
