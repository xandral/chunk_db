"""Verify an alarm as observed and as corrected, using htap_bench's 64-write export.

The last ten seconds of the fourth cycle have one deliberately delayed sample.
Only the selected alarm window is copied. The database is temporary.
"""
import argparse
import csv
from pathlib import Path
from tempfile import TemporaryDirectory

LO, HI = 23_000, 24_000
LATE_ID = 32 * LO + 16  # Sensor 16 at the inclusive lower edge.
CURRENT = "SELECT * FROM readings WHERE tick >= ? AND tick < ? ORDER BY id"
CAPTURED = "SELECT id, sensor, tick, v FROM at_alarm WHERE alarm = 1 ORDER BY id"
DIFF = """
    WITH live AS (
        SELECT r.* FROM readings r JOIN alarms a ON r.tick >= a.lo AND r.tick < a.hi
        WHERE a.alarm = 1
    ), frozen AS (SELECT * FROM at_alarm WHERE alarm = 1)
    SELECT coalesce(l.id, f.id), coalesce(l.sensor, f.sensor), coalesce(l.tick, f.tick),
           f.v, l.v,
           CASE WHEN f.id IS NULL THEN 'late' WHEN l.id IS NULL THEN 'missing'
                ELSE 'corrected' END
    FROM live l FULL JOIN frozen f USING (id)
    WHERE f.id IS NULL OR l.id IS NULL OR f.v IS DISTINCT FROM l.v
    ORDER BY 1
"""


def read(path):
    with path.open(newline="") as src:
        rows = csv.reader(src)
        if next(rows, []) != ["id", "sensor", "tick", "v"]:
            raise ValueError(f"Bad header in {path}")
        return [tuple(map(int, row)) for row in rows]


def check(db, expected, frozen):
    if db.execute(CURRENT, [LO, HI]).fetchall() != expected:
        raise ValueError("Current window differs from the CSV reference")
    if db.execute(CAPTURED).fetchall() != frozen:
        raise ValueError("Captured window changed")


def run(folder, db_path, show_diff=False):
    try:
        from duckdb import connect
    except ImportError:
        try:
            from _duckdb import connect
        except ImportError as exc:
            raise SystemExit("This example needs DuckDB: pip install duckdb==2.0.1") from exc

    # Build the reference independently of the SQL queries.
    base = read(folder / "base.csv")
    ops = read(folder / "ops.csv")
    by_id = {row[0]: row for row in base}
    if len(base) != 174_720 or len(by_id) != len(base) or LATE_ID not in by_id or len(ops) != 64:
        raise ValueError("Use the UCI export from htap_bench --writes 64")
    late = by_id.pop(LATE_ID)
    frozen = sorted(r for r in by_id.values() if LO <= r[2] < HI)
    for key, sensor, tick, value in ops:
        if by_id.get(key) != (key, sensor, tick, value - 1):
            raise ValueError("Expected a correction of an existing measurement")
        by_id[key] = (key, sensor, tick, value)
    by_id[late[0]] = late
    final = sorted(r for r in by_id.values() if LO <= r[2] < HI)
    delta = [(k, s, t, v, by_id[k][3], "corrected")
             for k, s, t, v in frozen if by_id[k][3] != v]
    corrections = len(delta)
    delta.append((*late[:3], None, late[3], "late"))
    if (len(frozen), len(final), corrections) != (7279, 7280, 8):
        raise ValueError("Expected the reference trace from htap_bench with its default seed")

    with connect(str(db_path), config={"threads": 2}) as db:
        print(db.execute("SELECT version()").fetchone()[0])
        db.execute("""CREATE TABLE readings (
            id BIGINT PRIMARY KEY, sensor BIGINT, tick BIGINT, v BIGINT)""")
        db.execute("""INSERT INTO readings
            SELECT * FROM read_csv(?, header=true,
              columns={'id':'BIGINT','sensor':'BIGINT','tick':'BIGINT','v':'BIGINT'})
            WHERE id <> ?""", [str(folder / "base.csv"), LATE_ID])
        db.execute("CREATE TABLE alarms (alarm BIGINT PRIMARY KEY, lo BIGINT, hi BIGINT)")
        db.execute("""CREATE TABLE at_alarm (
            alarm BIGINT, id BIGINT, sensor BIGINT, tick BIGINT, v BIGINT,
            PRIMARY KEY (alarm, id))""")
        db.execute("BEGIN")
        db.execute("INSERT INTO alarms VALUES (1, ?, ?)", [LO, HI])
        db.execute("""INSERT INTO at_alarm SELECT a.alarm, r.*
            FROM readings r JOIN alarms a ON r.tick >= a.lo AND r.tick < a.hi
            WHERE a.alarm = 1""")
        db.execute("COMMIT")
        check(db, frozen, frozen)

        # Two transactions interleaved deliberately, with a reader across the commit.
        with db.cursor() as reader:
            reader.execute("BEGIN")
            check(reader, frozen, frozen)
            db.execute("BEGIN")
            for i, (key, _, _, value) in enumerate(ops, start=1):
                db.execute("UPDATE readings SET v = ? WHERE id = ?", [value, key])
                if i == len(ops) // 2:
                    check(reader, frozen, frozen)
            db.execute("INSERT INTO readings VALUES (?, ?, ?, ?)", late)
            db.execute("COMMIT")
            check(reader, frozen, frozen)
            reader.execute("COMMIT")
            check(reader, final, frozen)

    with connect(str(db_path), read_only=True) as db:
        check(db, final, frozen)
        if db.execute("SELECT * FROM readings ORDER BY id").fetchall() != sorted(by_id.values()):
            raise ValueError("Global mismatch after reopen")
        differences = db.execute(DIFF).fetchall()
        if differences != sorted(delta):
            raise ValueError("Differences do not match the CSV reference")
    print(f"frozen={len(frozen)} current={len(final)} corrected={corrections} "
          f"late=1 held_read=ok reopen=ok checked={len(by_id)}")
    if show_diff:
        print("id", "sensor", "tick", "at_alarm", "current", "change", sep="\t")
        for row in differences:
            print(*("-" if x is None else x for x in row), sep="\t")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path, help="directory with base.csv and ops.csv")
    parser.add_argument("--diff", action="store_true", help="show the changed readings after reopen")
    args = parser.parse_args()
    with TemporaryDirectory() as tmp:
        run(args.folder, Path(tmp) / "alarms.duckdb", args.diff)
