"""DuckDB C API benchmark reader. Time binding and native materialization only."""

import ctypes as c
import os
from contextlib import ExitStack
from time import perf_counter_ns

import _duckdb


# Public duckdb.h ABI. Opaque handles are pointers, idx_t is uint64_t.
_lib = c.CDLL(_duckdb.__file__)
Handle, Idx, Int64 = c.c_void_p, c.c_uint64, c.c_int64
BIGINT = 5


class Result(c.Structure):
    _fields_ = [
        ("column_count", Idx), ("row_count", Idx), ("rows_changed", Idx),
        ("columns", Handle), ("error_message", c.c_char_p), ("internal_data", Handle),
    ]


def _api(name, result, *args):
    fn = getattr(_lib, "duckdb_" + name)
    fn.restype = result
    fn.argtypes = args
    return fn


Out, ResultPtr = c.POINTER(Handle), c.POINTER(Result)
_open = _api("open", c.c_int, c.c_char_p, Out)
_close = _api("close", None, Out)
_connect = _api("connect", c.c_int, Handle, Out)
_disconnect = _api("disconnect", None, Out)
_query = _api("query", c.c_int, Handle, c.c_char_p, ResultPtr)
_prepare = _api("prepare", c.c_int, Handle, c.c_char_p, Out)
_prepare_error = _api("prepare_error", c.c_char_p, Handle)
_destroy_prepare = _api("destroy_prepare", None, Out)
_nparams = _api("nparams", Idx, Handle)
_bind = _api("bind_int64", c.c_int, Handle, Idx, Int64)
_execute = _api("execute_prepared", c.c_int, Handle, ResultPtr)
_error = _api("result_error", c.c_char_p, ResultPtr)
_destroy_result = _api("destroy_result", None, ResultPtr)
_columns = _api("column_count", Idx, ResultPtr)
_type = _api("column_type", c.c_int, ResultPtr, Idx)
_chunks = _api("result_chunk_count", Idx, Result)
_chunk = _api("result_get_chunk", Handle, Result, Idx)
_size = _api("data_chunk_get_size", Idx, Handle)
_vector = _api("data_chunk_get_vector", Handle, Handle, Idx)
_data = _api("vector_get_data", c.POINTER(Int64), Handle)
_validity = _api("vector_get_validity", c.POINTER(Idx), Handle)
_destroy_chunk = _api("destroy_data_chunk", None, Out)


def _rows(result):
    if _columns(result) != 3 or any(_type(result, j) != BIGINT for j in range(3)):
        raise TypeError("expected three BIGINT columns")
    rows = []
    for i in range(_chunks(result)):
        chunk = Handle(_chunk(result, i))
        if not chunk:
            raise RuntimeError("DuckDB returned a missing chunk")
        try:
            n = _size(chunk)
            arrays = []
            for j in range(3):
                vector = _vector(chunk, j)
                mask = _validity(vector)
                if mask and any(~mask[k // 64] & (1 << min(n - k, 64)) - 1
                                for k in range(0, n, 64)):
                    raise ValueError("unexpected NULL in telemetry result")
                arrays.append(_data(vector)[:n])
            rows.extend(zip(*arrays))
        finally:
            _destroy_chunk(c.byref(chunk))
    return rows


class PreparedReader:
    """Single-threaded reader for statements returning sensor, tick, value."""

    def __init__(self, path):
        self.path = os.fsencode(path)
        self._statements = {}
        self._stack = ExitStack()

    def __enter__(self):
        db, self._con = Handle(), Handle()
        try:
            if _open(self.path, c.byref(db)):
                raise RuntimeError(f"cannot open DuckDB database {self.path!r}")
            self._stack.callback(_close, c.byref(db))
            if _connect(db, c.byref(self._con)):
                raise RuntimeError("DuckDB connection failed")
            self._stack.callback(_disconnect, c.byref(self._con))
            result = Result()
            try:
                if _query(self._con, b"SET threads=1", c.byref(result)):
                    raise RuntimeError(_error(result))
            finally:
                _destroy_result(c.byref(result))
            return self
        except BaseException:
            self._stack.close()
            raise

    def __exit__(self, *exc):
        self._statements.clear()
        self._stack.close()

    def prepare(self, name, sql):
        if name in self._statements:
            raise ValueError(f"duplicate query name {name}")
        stmt = Handle()
        failed = _prepare(self._con, sql.encode(), c.byref(stmt))
        self._stack.callback(_destroy_prepare, c.byref(stmt))
        if failed:
            raise RuntimeError(_prepare_error(stmt))
        self._statements[name] = stmt, _nparams(stmt)

    def read(self, name, *params):
        stmt, count = self._statements[name]
        if len(params) != count or any(not -(1 << 63) <= p < 1 << 63 for p in params):
            raise ValueError(f"expected {count} signed int64 parameters")
        result = Result()
        try:
            start = perf_counter_ns()
            for i, value in enumerate(params, 1):
                if _bind(stmt, i, value):
                    raise RuntimeError(f"failed to bind parameter {i}")
            if _execute(stmt, c.byref(result)):
                raise RuntimeError(_error(result))
            elapsed = perf_counter_ns() - start
            return elapsed, _rows(result)
        finally:
            _destroy_result(c.byref(result))
