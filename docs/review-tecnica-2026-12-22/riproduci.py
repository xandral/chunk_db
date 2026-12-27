"""Riproduce la review in copie temporanee, con le dipendenze Cargo già disponibili."""

import argparse
import io
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
from tempfile import TemporaryDirectory


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
PREVIOUS = HERE.parent / "review-generale-2026-12-21"
LEGACY = "0b63847965543782b055e14a3fc148ba0e05bf66"


def cargo(path, operation, *args, debug=False, **variables):
    profile = [] if debug else ["--release"]
    cmd = ["cargo", operation, "--locked", "--offline", *profile, *args]
    env = dict(os.environ, RAYON_NUM_THREADS="2", CARGO_TARGET_DIR=str(path / "target"))
    env.update({k: str(v) for k, v in variables.items()})
    print("+", *cmd, flush=True)
    subprocess.run(cmd, check=True, cwd=path, env=env)


def run_test(work, kind, name, *filters, **variables):
    cargo(work, "test", "--" + kind, name, "--", *filters,
          "--nocapture", "--test-threads=1", **variables)


def legacy_generator(path):
    archive = subprocess.check_output(
        ["git", "archive", LEGACY, "Cargo.toml", "Cargo.lock", "src", "examples"], cwd=ROOT
    )
    path.mkdir()
    with tarfile.open(fileobj=io.BytesIO(archive)) as source:
        source.extractall(path, filter="data")
    shutil.copyfile(HERE / "crea_legacy.rs", path / "examples/crea_legacy.rs")
    cargo(path, "build", "--example", "crea_legacy")
    suffix = ".exe" if os.name == "nt" else ""
    return path / "target/release/examples" / ("crea_legacy" + suffix)


def suite(work):
    for debug in (True, False):
        cargo(work, "test", "--all-targets", debug=debug)
    old_tests = [PREVIOUS / name for name in ("prove.rs", "controprove.rs")]
    (work / "tests/ieri.rs").write_bytes(b"\n".join(p.read_bytes() for p in old_tests))
    run_test(work, "test", "ieri")
    for example in ("htap_atomic", "htap_counterexamples"):
        cargo(work, "run", "--example", example, "--", "--strict")
    cargo(work, "clippy", "--lib", "--tests", "--message-format=short", debug=True)


def order_experiment(work):
    """Confronta l'ordine originale con due ordini imposti nella copia temporanea."""
    shutil.copyfile(HERE / "ordine.rs", work / "tests/ordine.rs")
    source = work / "src/write/batch_insert.rs"
    original = source.read_bytes()
    line = b"            while let Some(cell) = worklist.pop() {"
    if original.count(line) != 1:
        raise SystemExit("Il codice della suddivisione è cambiato. Rivedere il punto di prova.")
    try:
        for label, code in (
            ("originale", b""),
            ("prima hash 1", b"worklist.sort_unstable();"),
            ("prima hash 0", b"worklist.sort_unstable(); worklist.reverse();"),
        ):
            print(label, flush=True)
            if code:
                source.write_bytes(original.replace(line, b"            " + code + b"\n" + line))
            run_test(work, "test", "ordine")
    finally:
        source.write_bytes(original)


def measure(work, action, out):
    if action in ("misure", "allarme"):
        with (work / "examples/htap/persistent.rs").open("ab") as dest:
            dest.write(b"\n" + (HERE / "allarme.rs").read_bytes())
        run_test(work, "example", "htap_bench", "review_alarm",
                 REVIEW_ALARM_CSV=out / "allarme.csv")
    if action in ("misure", "spazio"):
        shutil.copyfile(HERE / "manutenzione.rs", work / "tests/manutenzione.rs")
        run_test(work, "test", "manutenzione", REVIEW_SPACE_CSV=out / "ingombri.csv")
    if action in ("misure", "layout"):
        cargo(work, "run", "--example", "decisive_layout_benchmark", "--",
              "--profile", "full", "--output", str(out / "layout.csv"))
        base = (work / "examples/decisive_layout_benchmark.rs").read_bytes()
        (work / "examples/layout_review.rs").write_bytes(
            base + b"\n" + (HERE / "layout.rs").read_bytes()
        )
        run_test(work, "example", "layout_review", "review_layout",
                 REVIEW_LAYOUT_CSV=out / "controllo.csv")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("azione", choices=["suite", "prove", "ordine", "misure", "allarme", "spazio", "layout"])
    parser.add_argument("--out", type=Path, help="Nuova directory per i CSV delle misure")
    args = parser.parse_args()
    if args.azione in ("suite", "prove", "ordine"):
        if args.out:
            parser.error("--out si usa solo con le misure")
    elif not args.out or args.out.exists():
        parser.error("specificare con --out una directory ancora da creare")

    with TemporaryDirectory(prefix="chunkdb-review-") as tmp:
        root = Path(tmp).resolve()
        work = root / "work"
        work.mkdir()
        for folder in ("src", "tests", "examples"):
            shutil.copytree(ROOT / folder, work / folder)
        for file in ("Cargo.toml", "Cargo.lock"):
            shutil.copyfile(ROOT / file, work / file)
        if args.azione == "suite":
            suite(work)
        elif args.azione == "ordine":
            order_experiment(work)
        elif args.azione == "prove":
            generator = legacy_generator(root / "legacy")
            shutil.copyfile(HERE / "prove.rs", work / "tests/oggi.rs")
            run_test(work, "test", "oggi", CREA_LEGACY=generator)
        else:
            args.out.mkdir(parents=True)
            measure(work, args.azione, args.out.resolve())


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.returncode) from error
