"""Ripete le quattro controprove e il controllo originale in una copia temporanea."""

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import tempfile


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ripeti", type=int, default=1)
    parser.add_argument("--controllo-flush", action="store_true",
                        help="sincronizza il catalogo prima del clear nella sola copia")
    args = parser.parse_args()
    if args.ripeti < 1:
        parser.error("--ripeti richiede un intero positivo")
    env = dict(os.environ, RAYON_NUM_THREADS="2")
    for key in ("CHUNK_DB_REVIEW_CHILD", "CHUNKDB_AUDIT_GC_CHILD", "CHUNKDB_AUDIT_TRANSFER_CHILD"):
        env.pop(key, None)
    with tempfile.TemporaryDirectory(prefix="chunkdb-controprove-") as tmp:
        work = Path(tmp)
        # A shared Cargo target can reuse the control library when the next
        # copy restores the original sources with older modification times.
        env["CARGO_TARGET_DIR"] = str(work / "target")
        for name in ("Cargo.toml", "Cargo.lock"):
            shutil.copyfile(ROOT / name, work / name)
        for name in ("src", "examples"):
            shutil.copytree(ROOT / name, work / name)
        (work / "tests").mkdir()
        (work / "tests/audit.rs").write_text(
            "\n".join((HERE / name).read_text(encoding="utf-8")
                      for name in ("prove.rs", "controprove.rs")), encoding="utf-8")

        if args.controllo_flush:
            path = work / "src/write/compaction.rs"
            original = path.read_text(encoding="utf-8")
            anchor = "            // Only clear patches up to compact_tx"
            if original.count(anchor) != 1 or "self.catalog.flush()?" in original:
                parser.error("Il codice è cambiato. Rivedere il punto di sincronizzazione.")
            path.write_text(original.replace(anchor, "            self.catalog.flush()?;\n" + anchor),
                            encoding="utf-8")
            print("Controllo con sincronizzazione aggiuntiva nella copia.", flush=True)

        command = ["cargo", "test", "--offline", "--locked", "--release", "--test", "audit",
                   "--", "--nocapture", "--test-threads=1", "audit_",
                   "acknowledged_operations_survive_process_exit"]
        result = 0
        for i in range(args.ripeti):
            print(f"Esecuzione {i+1}/{args.ripeti}", flush=True)
            code = subprocess.run(command, cwd=work, env=env, check=False).returncode
            result = code or result
        return result


if __name__ == "__main__":
    raise SystemExit(main())
