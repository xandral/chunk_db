"""Esegue le prove della revisione in una copia temporanea del progetto."""

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import tempfile


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
EXIT_TEST = "acknowledged_operations_survive_process_exit"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--solo-uscita", action="store_true",
                      help="esegui solo la prova di uscita del processo")
    mode.add_argument("--controllo-flush", action="store_true",
                      help="ripeti la prova di uscita sincronizzando il catalogo nella copia")
    parser.add_argument("--ripeti", type=int, default=1, help="numero di esecuzioni")
    args = parser.parse_args()
    if args.ripeti < 1:
        parser.error("--ripeti richiede un intero positivo")

    env = os.environ.copy()
    env.pop("CHUNK_DB_REVIEW_CHILD", None)
    env["RAYON_NUM_THREADS"] = "2"
    with tempfile.TemporaryDirectory(prefix="chunkdb-review-") as tmp:
        work = Path(tmp)
        for name in ("Cargo.toml", "Cargo.lock"):
            shutil.copyfile(ROOT / name, work / name)
        for name in ("src", "examples"):
            shutil.copytree(ROOT / name, work / name)
        (work / "tests").mkdir()
        shutil.copyfile(HERE / "prove.rs", work / "tests/review_general.rs")

        if args.controllo_flush:
            path = work / "src/write/compaction.rs"
            original = path.read_text(encoding="utf-8")
            anchor = "            // Only clear patches up to compact_tx"
            if original.count(anchor) != 1 or "self.catalog.flush()?" in original:
                parser.error("Compattazione cambiata. Verificare il punto di controllo.")
            path.write_text(original.replace(anchor, "            self.catalog.flush()?;\n" + anchor),
                            encoding="utf-8")
            print("Controllo nella copia temporanea con catalog.flush() prima del clear.", flush=True)

        command = ["cargo", "test", "--locked", "--release", "--test", "review_general",
                   "--", "--nocapture", "--test-threads=1"]
        if args.solo_uscita or args.controllo_flush:
            command.extend(["--exact", EXIT_TEST])
        status = 0
        for run in range(1, args.ripeti + 1):
            print(f"Esecuzione {run}/{args.ripeti}", flush=True)
            code = subprocess.run(command, cwd=work, env=env, check=False).returncode
            if code:
                status = code
        return status


if __name__ == "__main__":
    raise SystemExit(main())
