"""Clients used by the same Python harness. Never connect to a system PostgreSQL."""
import ctypes as c
import os
import sqlite3
import struct
import uuid
from array import array
from itertools import chain
from pathlib import Path

from workload import check, load

I64 = c.c_int64
ERROR = -(1 << 63)


class Answer(c.Structure):
    _fields_ = [("result", I64), ("capture_ns", I64)]


def success(value):
    check(value != ERROR, "ChunkDB call failed, see Rust stderr")
    return value


def disk_files(folder, suffix):
    sizes = {p: p.stat().st_size for p in folder.rglob("*") if p.is_file()}
    return dict(bytes=sum(sizes.values()), files=len(sizes),
                wal_bytes=sum(v for p, v in sizes.items() if p.name.endswith(suffix)))


class Chunk:
    def __init__(self, kind, folder, library):
        self.kind = kind
        self.folder = folder
        os.environ["CHUNK_BENCH_PATH"] = str(folder / "db")
        # CDLL releases the GIL during the entire Rust operation.
        self.api = c.CDLL(str(library))
        self.api.bench_control.argtypes = [c.c_int]
        self.api.bench_control.restype = I64
        self.api.bench_write.argtypes = [c.c_int, c.c_void_p, c.c_size_t]
        self.api.bench_write.restype = I64
        self.api.bench_read.argtypes = [I64] * 4 + [c.c_void_p, c.c_size_t]
        self.api.bench_read.restype = Answer
        self.version = "workspace"
        self.conn = None

    def control(self, command):
        return success(self.api.bench_control(command))

    def open(self, create):
        self.control((3 if self.kind == "adaptive" else 2) if create else 1)

    def new_reader(self):
        return None

    def close(self):
        self.control(0)

    def pin(self, reader):
        self.control(5)

    def release(self, reader):
        self.control(6)

    def load(self, path):
        self.write("load", load(path))

    def write(self, op, batch):
        packed = array("q", chain.from_iterable(batch))
        check(packed.itemsize == 8 and len(packed) == len(batch) * 4, "invalid row")
        mode = {"load": 0, "update": 1, "append": 2, "delete": 3}[op]
        count = self.api.bench_write(mode, packed.buffer_info()[0], len(batch))
        check(success(count) == len(batch), "missing rows")

    def read(self, reader, q):
        args = (q.key, q.sensor, q.lo, q.hi)
        if q.rows:
            # At most 17 samples per tick. The full audit runs in bounded pages.
            capacity = (q.hi - q.lo) * 17
            buffer = array("q", [0]) * (4 * capacity)
            res = self.api.bench_read(*args, buffer.buffer_info()[0], capacity)
            used = success(res.result)
            return list(struct.iter_unpack("=qqqq", memoryview(buffer)[:4 * used])), res.capture_ns
        res = self.api.bench_read(*args, None, 0)
        return success(res.result), res.capture_ns

    def stats(self):
        return dict(**disk_files(self.folder, ".wal"), chunks=self.control(7))

    def maintain(self, initial=False):
        self.control(8 if initial else 4)

    def cleanup(self):
        pass


class SQL:
    def __init__(self, kind, folder, socket):
        self.kind = kind
        self.path = folder / "data.db"
        self.socket = socket
        self.schema = "cdb_" + uuid.uuid4().hex
        self.pg = kind == "postgres"
        self.lite = kind == "sqlite"
        self.param = "%s" if self.pg else "?"
        self.conn = None
        self.created = False
        if self.pg:
            import psycopg
            self.module = psycopg
        elif self.lite:
            self.module = sqlite3
        else:
            import duckdb
            self.module = duckdb

    def _connect(self, create=False):
        if self.lite:
            db = sqlite3.connect(self.path, isolation_level=None, check_same_thread=False,
                                 timeout=15, cached_statements=64)
            check(db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal", "WAL")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA cache_size=-65536")
            check(db.execute("PRAGMA synchronous").fetchone()[0] == 2, "synchronous")
            self.version = sqlite3.sqlite_version
        elif self.pg:
            check(self.socket is not None, "pass the private --socket directory")
            socket = Path(self.socket).resolve()
            db = self.module.connect(host=str(socket), port=58963, dbname="postgres",
                                     autocommit=True, prepare_threshold=1, connect_timeout=5)
            data, listen, sync, commit = db.execute(
                "SELECT current_setting('data_directory'), current_setting('listen_addresses'),"
                " current_setting('fsync'), current_setting('synchronous_commit')").fetchone()
            check(Path(data).resolve() == socket / "cluster" and not listen and
                  sync == commit == "on", "expected a private, synchronous, socket-only server")
            self.version = str(db.info.server_version) + "/psycopg-" + self.module.__version__
            if create:
                db.execute("CREATE SCHEMA " + self.schema)
                self.created = True
            db.execute("SET search_path TO " + self.schema)
            db.execute("SET jit=off")
            db.execute("SET max_parallel_workers_per_gather=1")
        else:
            # FULL also empties the cache of the disk on macOS, like ChunkDB does.
            db = self.module.connect(str(self.path), config={"threads": 2, "fsync_mode": "FULL"})
            self.version = self.module.__version__
            check(db.execute("SELECT current_setting('fsync_mode')").fetchone()[0] == "FULL", "fsync")
        return db

    def open(self, create):
        self.conn = self._connect(create)
        if create:
            self.conn.execute("CREATE TABLE samples (id " +
                              ("INTEGER" if self.lite else "BIGINT") +
                              " PRIMARY KEY, sensor BIGINT NOT NULL, tick BIGINT NOT NULL, v BIGINT NOT NULL)")

    def new_reader(self):
        if not (self.pg or self.lite):
            return self.conn.cursor()
        return self._connect()

    def close(self):
        self.conn.close()
        self.conn = None

    def cleanup(self):
        if self.pg and self.created:
            # Only the unique schema created by this object in the private cluster.
            with self._connect() as db:
                db.execute("DROP SCHEMA " + self.schema + " CASCADE")

    def pin(self, reader):
        reader.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY" if self.pg else "BEGIN")

    def release(self, reader):
        reader.execute("COMMIT")

    def load(self, path):
        if self.lite:
            self.write("append", load(path))
        elif self.pg:
            with self.conn.cursor().copy("COPY samples FROM STDIN WITH (FORMAT CSV)") as copy:
                with path.open("rb") as f:
                    while block := f.read(1024 * 1024):
                        copy.write(block)
        else:
            escaped = str(path).replace("'", "''")
            self.conn.execute(f"COPY samples FROM '{escaped}' (FORMAT CSV, HEADER false)")
        if self.pg or self.lite:
            self.conn.execute("CREATE INDEX by_tick ON samples(tick)")
            self.conn.execute("CREATE INDEX by_sensor ON samples(sensor,tick)")
        self.conn.execute("ANALYZE samples")

    def write(self, op, batch):
        if self.lite:
            sql, params = {
                "update": ("UPDATE samples SET v=? WHERE id=?", ((r[3], r[0]) for r in batch)),
                "append": ("INSERT INTO samples VALUES(?,?,?,?)", batch),
                "delete": ("DELETE FROM samples WHERE id=?", ((r[0],) for r in batch)),
            }[op]
            self.conn.execute("BEGIN")
            try:
                cur = self.conn.executemany(sql, params)
                check(cur.rowcount == len(batch), "missing rows")
                self.conn.execute("COMMIT")
            except BaseException:
                self.conn.execute("ROLLBACK")
                raise
            return
        p = self.param
        if op == "append":
            tpl = "(" + ",".join([p] * 4) + ")"
            sql = "INSERT INTO samples VALUES " + ",".join([tpl] * len(batch))
            params = list(chain.from_iterable(batch))
        elif op == "delete":
            sql = "DELETE FROM samples WHERE id IN (" + ",".join([p] * len(batch)) + ")"
            params = [r[0] for r in batch]
        elif len(batch) == 1:
            sql = f"UPDATE samples SET v={p} WHERE id={p}"
            params = [batch[0][3], batch[0][0]]
        else:
            data = ",".join([f"({p},{p})"] * len(batch))
            sql = (f"UPDATE samples SET v=src.v FROM (VALUES {data}) AS src(id,v) "
                   "WHERE samples.id=src.id")
            params = list(chain.from_iterable((r[0], r[3]) for r in batch))
        cur = self.conn.execute(sql, params)
        count = cur.rowcount if self.pg else cur.fetchone()[0]
        check(count == len(batch), (op, count, len(batch)))

    def read(self, reader, q):
        columns = "id,sensor,tick,v" if q.rows else "v" if q.key >= 0 else "SUM(v)"
        sql = "SELECT " + columns + " FROM samples"
        p, terms, args = self.param, [], []
        if q.key >= 0:
            terms.append("id=" + p)
            args.append(q.key)
        if q.sensor >= 0:
            terms.append("sensor=" + p)
            args.append(q.sensor)
        if q.lo >= 0:
            terms.append(f"tick>={p} AND tick<{p}")
            args.extend((q.lo, q.hi))
        if terms:
            sql += " WHERE " + " AND ".join(terms)
        cur = reader.execute(sql, args or None, binary=True) if self.pg else reader.execute(sql, args)
        if q.rows:
            return cur.fetchall(), -1
        return int(cur.fetchone()[0]), -1

    def stats(self):
        if self.pg:
            size, lsn = self.conn.execute(
                "SELECT pg_total_relation_size('samples'),"
                " pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')").fetchone()
            return dict(bytes=size, wal_lsn=int(lsn))
        return disk_files(self.path.parent, "-wal" if self.lite else ".wal")

    def maintain(self, initial=False):
        if self.pg:
            self.conn.execute("VACUUM (ANALYZE) samples")
            self.conn.execute("CHECKPOINT")
        elif self.lite:
            check(not self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0], "checkpoint busy")
        else:
            self.conn.execute("CHECKPOINT")
