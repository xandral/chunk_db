"""Integration tests against a real DuckDB catalog and the release optimizer."""

from http.client import HTTPConnection
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from threading import Thread
import unittest
from unittest.mock import patch

from http_api import build_server
from service import Archive, OPTIMIZER


def sample(t, sensor="m"):
    return {"sensor": sensor, "timestamp": t, "rpm": 1240}


class ArchiveTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.archive = Archive(self.root, target_rows=2, flush_rows=4)
        self.addCleanup(lambda: self.archive.close())

    def test_duplicates_late_arrivals_and_restart(self):
        self.archive.append([sample(0), sample(-1), sample(0), sample(0, "other")])
        self.assertEqual(self.archive.status(), {"hot_rows": 0, "cold_rows": 4, "segments": 1})
        self.archive.append([sample(-2), sample(1)])
        self.archive.close()
        self.archive = Archive(self.root)
        rows = self.archive.query("m", -2, 1)["measurements"]
        self.assertEqual([x["timestamp"] for x in rows], [-2, -1, 0, 0])
        self.assertIsNone(rows[0]["temperature_c"])
        self.assertTrue(self.archive.query("m", -2, 1, 3)["truncated"])
        self.assertEqual(self.archive.flush(), {"flushed": 2})
        self.assertEqual(self.archive.flush(), {"flushed": 0})
        self.assertEqual(self.archive.query("m", -2, 1)["measurements"], rows)
        self.assertEqual(self.archive.query("m", 1, 2)["candidate_segments"], 1)
        self.assertEqual(self.archive.query("other", -2, 2)["candidate_segments"], 1)
        self.assertEqual(self.archive.query("m", 2, 3)["candidate_segments"], 0)

    def test_failed_publication_preserves_committed_hot_rows(self):
        self.archive.append([sample(1)])
        # Simulate a crash after the file was published but before catalog commit.
        run = subprocess.run

        def fail(*args, **kwargs):
            run(*args, **kwargs)
            raise RuntimeError("interrupted")

        with patch("service.subprocess.run", fail), self.assertRaises(RuntimeError):
            self.archive.append([sample(2), sample(3), sample(4)])
        self.archive.close()
        self.archive = Archive(self.root)
        self.assertEqual(self.archive.status(), {"hot_rows": 1, "cold_rows": 0, "segments": 0})
        self.archive.flush()
        self.assertEqual(len(list(self.archive.segments.glob("*.parquet"))), 2)
        self.assertEqual(len(self.archive.query("m", 0, 5)["measurements"]), 1)

    def test_invalid_batch_is_atomic(self):
        for bad in [sample(True), sample(1, " "), sample(1) | {"foo": 1},
                    sample(1) | {"rpm": float("inf")}, sample(1) | {"rpm": False}]:
            with self.assertRaises(ValueError):
                self.archive.append([sample(0), bad])
        self.assertEqual(self.archive.status()["hot_rows"], 0)
        with self.assertRaises(ValueError):
            self.archive.query("m", 1, 1)

    def test_epoch_limits_before_and_after_flush(self):
        bound = 2**63
        self.archive.append([sample(-bound), sample(bound - 1)])
        for _ in range(2):
            rows = self.archive.query("m", -bound, bound)["measurements"]
            self.assertEqual([x["timestamp"] for x in rows], [-bound, bound - 1])
            self.archive.flush()
        with self.assertRaises(ValueError):
            self.archive.append([sample(bound)])

    def test_seed_and_http(self):
        seed = self.root / "time.parquet"
        subprocess.run([OPTIMIZER, "generate", seed, "--cycles", "1"], check=True)
        self.archive.target_rows = 8192
        self.archive.seed(seed)
        with self.assertRaises(ValueError):
            self.archive.seed(seed)
        with build_server(self.archive, 0) as server:
            thread = Thread(target=server.serve_forever)
            thread.start()

            def request(method, path, body=None, expected=200):
                conn = HTTPConnection("127.0.0.1", server.server_port, timeout=10)
                try:
                    data = None if body is None else json.dumps(body)
                    conn.request(method, path, data, {"Content-Type": "application/json"})
                    response = conn.getresponse()
                    self.assertEqual(response.status, expected)
                    return json.loads(response.read())
                finally:
                    conn.close()

            try:
                self.assertEqual(request("GET", "/status")["cold_rows"], 149_770)
                request("POST", "/measurements", [{}], expected=400)
                request("POST", "/measurements", [sample(1735689900001, "motor-002")])
                query = "/measurements?sensor=motor-002&from_ms=1735689900000&to_ms=1735689900002"
                rows = request("GET", query)["measurements"]
                self.assertEqual(len(rows), 3)
                self.assertEqual(request("POST", "/flush"), {"flushed": 1})
                self.assertEqual(request("GET", query)["measurements"], rows)
            finally:
                server.shutdown()
                thread.join()


if __name__ == "__main__":
    unittest.main()
