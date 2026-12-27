"""Local append-only sensor archive. Build the Rust telemetry example before use."""

import argparse
from contextlib import closing, contextmanager
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

import duckdb

from http_api import serve


OPTIMIZER = Path(__file__).resolve().parents[2] / "target/release/examples/telemetry"
COLUMNS = ("sensor", "timestamp", "temperature_c", "vibration_mm_s", "rpm", "status")
METRICS = COLUMNS[2:5]
MAX_ROWS = 2_000_000  # The in-memory limit in telemetry.rs.
BATCH_LIMIT = 10_000
FLUSH_ROWS = 500_000
TARGET_ROWS = 65_536


def validate_key(sensor, timestamp):
    if not isinstance(sensor, str) or not sensor.strip():
        raise ValueError("Expected a non-empty sensor ID")
    if type(timestamp) is not int or not -(2**63) <= timestamp < 2**63:
        raise ValueError("Expected signed 64-bit epoch milliseconds")


def measurement(row):
    if not isinstance(row, dict) or row.keys() - set(COLUMNS):
        raise ValueError("Invalid measurement or unknown fields")
    validate_key(row.get("sensor"), row.get("timestamp"))
    if row.get("status") is not None and not isinstance(row["status"], str):
        raise ValueError("Expected a string or null for status")
    result = {key: row.get(key) for key in COLUMNS}
    for key in METRICS:
        value = row.get(key)
        if value is not None:
            if type(value) not in (int, float) or not abs(value) <= sys.float_info.max:
                raise ValueError(f"Expected a finite number or null for {key}")
            result[key] = float(value)
    return result


class Archive:
    """One writer, one connection. Only catalogued segments are visible."""

    def __init__(self, directory, optimizer=OPTIMIZER, flush_rows=FLUSH_ROWS, target_rows=TARGET_ROWS):
        if not (1 <= flush_rows <= MAX_ROWS and 1 <= target_rows <= MAX_ROWS):
            raise ValueError(f"Row limits must be between 1 and {MAX_ROWS}")
        self.root = Path(directory).resolve()
        self.segments = self.root / "segments"
        self.optimizer = Path(optimizer).resolve(strict=True)
        self.flush_rows = flush_rows
        self.target_rows = target_rows
        self.segments.mkdir(parents=True, exist_ok=True)
        self.db = duckdb.connect(str(self.root / "archive.duckdb"))
        self.db.execute("""
            CREATE TABLE IF NOT EXISTS hot (
                sensor VARCHAR NOT NULL, "timestamp" BIGINT NOT NULL,
                temperature_c DOUBLE, vibration_mm_s DOUBLE, rpm DOUBLE, status VARCHAR
            );
            CREATE TABLE IF NOT EXISTS spans (
                segment VARCHAR, sensor VARCHAR, first_ms BIGINT, last_ms BIGINT, n BIGINT,
                PRIMARY KEY (segment, sensor)
            )
        """)

    def close(self):
        self.db.close()

    @contextmanager
    def _transaction(self):
        self.db.begin()
        try:
            yield
        except BaseException:
            self.db.rollback()
            raise
        self.db.commit()

    def _hot_count(self):
        return self.db.execute("SELECT count(*) FROM hot").fetchall()[0][0]

    def status(self):
        segments, cold = self.db.execute(
            "SELECT count(DISTINCT segment), coalesce(sum(n), 0) FROM spans"
        ).fetchall()[0]
        return {"hot_rows": self._hot_count(), "cold_rows": cold, "segments": segments}

    def append(self, rows):
        if not isinstance(rows, list) or not 1 <= len(rows) <= BATCH_LIMIT:
            raise ValueError(f"Send between 1 and {BATCH_LIMIT} measurements per batch")
        values = [measurement(row) for row in rows]
        with self._transaction():
            count = self._hot_count()
            flushed = 0
            if count + len(rows) > MAX_ROWS:
                flushed = self._flush(count)
                count = 0
            self.db.execute("""
                INSERT INTO hot SELECT v.* FROM (
                    SELECT unnest(?::STRUCT(sensor VARCHAR, "timestamp" BIGINT,
                        temperature_c DOUBLE, vibration_mm_s DOUBLE, rpm DOUBLE, status VARCHAR)[]) AS v
                )
            """, [values])
            count += len(rows)
            if count >= self.flush_rows:
                flushed += self._flush(count)
        return {"inserted": len(rows), "flushed": flushed}

    def seed(self, source):
        """One-time import into an empty archive, with the demo schema."""
        path = str(Path(source).resolve(strict=True))
        with self._transaction():
            if self._hot_count() or self.db.execute("SELECT 1 FROM spans LIMIT 1").fetchall():
                raise ValueError("Seed requires an empty archive")
            schema = self.db.execute(
                "DESCRIBE FROM read_parquet(?, hive_partitioning=false)", [path]
            ).fetchall()
            expected = self.db.execute("DESCRIBE hot").fetchall()
            if sorted(r[:2] for r in schema) != sorted(r[:2] for r in expected):
                raise ValueError("Seed file must match the telemetry schema")
            self.db.execute("""
                INSERT INTO hot BY NAME SELECT * FROM read_parquet(?, hive_partitioning=false)
            """, [path])
            count = self._hot_count()
            if not 1 <= count <= MAX_ROWS or self.db.execute("""
                SELECT 1 FROM hot WHERE NOT isfinite(temperature_c)
                    OR NOT isfinite(vibration_mm_s) OR NOT isfinite(rpm) LIMIT 1
            """).fetchall():
                raise ValueError("Invalid seed size or non-finite value")
            self._flush(count)

    def flush(self):
        with self._transaction():
            return {"flushed": self._flush(self._hot_count())}

    def _flush(self, count):
        if count == 0:
            return 0
        # The optimizer publishes a new immutable file before the catalog commit.
        # On rollback an unreferenced file is harmless. Never glob this directory.
        output = self.segments / f"{uuid4().hex}.parquet"
        with TemporaryDirectory(dir=self.root) as tmp:
            raw = Path(tmp) / "hot.parquet"
            self.db.execute("COPY hot TO ? (FORMAT PARQUET, COMPRESSION SNAPPY)", [str(raw)])
            subprocess.run([self.optimizer, "optimize", raw, output,
                            "--target-rows", str(self.target_rows)],
                           check=True, stdout=subprocess.DEVNULL)
        self.db.execute("""
            INSERT INTO spans
            SELECT ?, sensor, min("timestamp"), max("timestamp"), count(*)
            FROM read_parquet(?, hive_partitioning=false) GROUP BY sensor
        """, [output.name, str(output)])
        written = self.db.execute(
            "SELECT sum(n) FROM spans WHERE segment = ?", [output.name]
        ).fetchall()[0][0]
        if written != count:
            raise RuntimeError("Segment row count mismatch")
        self.db.execute("DELETE FROM hot")
        return written

    def query(self, sensor, from_ms, to_ms, limit=1000):
        validate_key(sensor, from_ms)
        # A half-open window must also be able to include INT64_MAX.
        if type(to_ms) is not int or to_ms > 2**63:
            raise ValueError("Invalid exclusive upper bound")
        if from_ms >= to_ms or type(limit) is not int or not 1 <= limit <= BATCH_LIMIT:
            raise ValueError(f"Expected from_ms < to_ms and limit between 1 and {BATCH_LIMIT}")
        segments = self.db.execute("""
            SELECT segment FROM spans
            WHERE sensor = ? AND first_ms < ? AND last_ms >= ?
        """, [sensor, to_ms, from_ms]).fetchall()
        source = "SELECT * FROM hot"
        params = []
        if segments:
            source += " UNION ALL SELECT * FROM read_parquet(?, hive_partitioning=false)"
            params.append([str(self.segments / name) for (name,) in segments])
        rows = self.db.execute(f"""
            SELECT * FROM ({source})
            WHERE sensor = ? AND "timestamp" >= ? AND "timestamp" < ?
            ORDER BY "timestamp", temperature_c, vibration_mm_s, rpm, status LIMIT ?
        """, [*params, sensor, from_ms, to_ms, limit + 1]).fetchall()
        return {"measurements": [dict(zip(COLUMNS, row)) for row in rows[:limit]],
                "truncated": len(rows) > limit, "candidate_segments": len(segments)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dir", type=Path, required=True)
    parser.add_argument("--optimizer", type=Path, default=OPTIMIZER)
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--flush-rows", type=int, default=FLUSH_ROWS)
    parser.add_argument("--target-rows", type=int, default=TARGET_ROWS)
    parser.add_argument("--seed", type=Path, help="Import one recording on first startup only")
    args = parser.parse_args()
    with closing(Archive(args.dir, args.optimizer, args.flush_rows, args.target_rows)) as archive:
        if args.seed:
            archive.seed(args.seed)
        try:
            serve(archive, args.port)
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
