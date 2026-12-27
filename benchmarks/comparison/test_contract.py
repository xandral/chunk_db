"""Negative controls for the comparator. These tests run without any database."""
import unittest

from live import plans
from summarize import latency, rank
from trial import verify_interleaving
from workload import Model, Query, STEPS, TICKS, corrections, stream_batches


def samples(ticks, start=0):
    return [(32 * t + s, s, t, t - s) for t in range(start, start + ticks)
            for s, step in enumerate(STEPS) if t % step == 0]


class Visibility(unittest.TestCase):
    def setUp(self):
        self.base = [(0, 0, 0, 10), (1, 1, 0, 20)]
        self.updated = [(0, 0, 0, 11), (1, 1, 0, 21)]
        self.writes = [(0, 10, 20, ("update", self.updated), None)]

    def read(self, answer, start=12, end=18, q=Query("full")):
        return verify_interleaving(Model(self.base), self.writes, [(0, start, end, q, (answer, -1))])

    def test_committed_prefix(self):
        for result in (30, 32):
            self.assertEqual(self.read(result), 1)
        self.assertEqual(self.read(30, 2, 8), 0)
        self.assertEqual(self.read(32, 21, 28), 0)

    def test_reject_partial_future_and_stale(self):
        for args in [(31, 12, 18), (32, 0, 9), (30, 21, 30)]:
            with self.assertRaises(AssertionError):
                self.read(*args)

    def test_exact_projection(self):
        q = Query("rows1", lo=0, hi=100, rows=True)
        self.assertEqual(self.read(self.updated[::-1], q=q), 1)
        for actual in [[self.base[0], self.updated[1]], self.base[:1] * 2,
                       [(0, 0, 0, 20), (1, 1, 0, 10)]]:
            with self.assertRaises(AssertionError):
                self.read(actual, q=q)

    def test_many_writes_during_a_scan(self):
        self.writes.append((0, 30, 40, ("update", [(1, 1, 0, 22)]), None))
        for total in (30, 32, 33):
            self.assertEqual(self.read(total, 5, 50), 1)
        with self.assertRaises(AssertionError):
            self.read(31, 5, 50)


class Workload(unittest.TestCase):
    def test_uniform_batch_and_single_have_the_same_changes(self):
        base = samples(TICKS)
        a, b = Model(base), Model(base)
        for changes in corrections(a, 64, 1, 42, len(base)):
            a.apply("update", changes)
        for changes in corrections(b, 1, 64, 42, len(base)):
            b.apply("update", changes)
        self.assertEqual(a.rows, b.rows)
        self.assertEqual(b.total, sum(r[-1] for r in base) + 64)

    def test_late_arrivals_and_batch_wait(self):
        tail = samples(500, TICKS)
        batches = stream_batches(tail, 5)
        self.assertEqual(sorted(r for b in batches for r in b), tail)
        self.assertEqual(batches[4][-1][1:3], (6, TICKS + 9))
        plans_a = plans(tail, TICKS, 5, "immediate")
        plans_b = plans(tail, TICKS, 5, "grouped")
        self.assertEqual(plans_a[1], plans_b[1])
        self.assertEqual(len(plans_a[2]), 10)
        self.assertEqual(len(plans_b[2]), 1)
        due, queued = next(iter(plans_b[2].items()))
        self.assertEqual(due - queued[0], 4_500_000_000)
        models = [Model([]), Model([])]
        for model, (writes, _, _) in zip(models, [plans_a, plans_b]):
            for _, item in writes:
                model.apply(*item)
        self.assertEqual(models[0].rows, models[1].rows)
        self.assertEqual(models[0].total, sum(r[-1] for r in tail) + 80)

    def test_quantiles_include_queueing(self):
        self.assertEqual(rank(range(1, 101), 95), 95)
        event = dict(due_ns=2_000_000, start_ns=7_000_000, end_ns=9_000_000, capture_ns=-1)
        result = latency([event])
        self.assertEqual((result["queue95_ms"], result["service95_ms"], result["p95_ms"]), (5, 2, 7))
        self.assertIsNone(result["p99_ms"])


if __name__ == "__main__":
    unittest.main()
