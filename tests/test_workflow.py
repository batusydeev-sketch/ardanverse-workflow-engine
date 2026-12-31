from datetime import datetime, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from workflow_engine import LostLease, Queue, STAGES


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "studio.sqlite"
        self.now = 1000
        self.queue = self.open()

    def open(self):
        queue = Queue(self.path, cap=100, clock=lambda: self.now)
        self.addCleanup(queue.db.close)
        return queue

    def test_restart_resumes_stage_and_rejects_stale_worker(self):
        self.queue.add("test")
        self.queue.complete(self.queue.claim(), "topic.json")
        stale = self.queue.claim(lease_seconds=5)
        self.now += 5
        other = self.open()
        fresh = other.claim()
        self.assertEqual(fresh["step"], 1)
        self.assertEqual(json.loads(fresh["artifacts"]), {"topic": "topic.json"})
        with self.assertRaises(LostLease):
            self.queue.complete(stale, "stale.json")
        other.complete(fresh, "research.json")

    def test_backoff_and_attempt_limit(self):
        self.queue.add("test")
        for delay in (2, 4, 8):
            self.queue.fail(self.queue.claim(), "test")
            self.assertIsNone(self.queue.claim())
            self.now += delay
        self.assertIsNone(self.queue.claim())
        self.assertEqual(self.queue.db.execute("SELECT state FROM jobs").fetchone()[0], "failed")

    def test_budget_retry_is_idempotent_and_cap_is_shared(self):
        self.queue.add("first")
        first = self.queue.claim(lease_seconds=5)
        self.assertTrue(self.queue.reserve(first, 60))
        self.now += 5
        other = self.open()
        retry = other.claim()
        self.assertTrue(other.reserve(retry, 60))
        self.assertTrue(other.reserve(retry, 1))
        self.queue.add("second")
        second = other.claim()
        self.assertFalse(other.reserve(second, 41))
        self.assertEqual(other.db.execute("SELECT SUM(cents) FROM ledger").fetchone()[0], 60)
        self.assertEqual(other.db.execute("SELECT state FROM jobs WHERE id='second'").fetchone()[0],
                         "budget_blocked")

    def test_month_rollover_preserves_history(self):
        self.queue.add("test")
        self.assertTrue(self.queue.reserve(self.queue.claim(lease_seconds=5), 100))
        self.now = datetime(1970, 2, 1, tzinfo=timezone.utc).timestamp()
        self.assertTrue(self.queue.reserve(self.open().claim(), 100))
        rows = self.queue.db.execute("SELECT month, cents FROM ledger ORDER BY month")
        self.assertEqual([tuple(row) for row in rows], [("1970-01", 100), ("1970-02", 100)])


class StandaloneTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "workflow.sqlite"

    def test_custom_stages_and_completion(self):
        q = Queue(self.path, stages=("prepare", "check"))
        self.addCleanup(q.close)
        q.add("job")
        q.add("job")
        for stage in q.stages:
            job = q.claim()
            self.assertEqual(q.stages[job["step"]], stage)
            q.complete(job, stage + ".json")
        self.assertIsNone(q.claim())
        row, = q.status()
        self.assertEqual(row["state"], "awaiting_approval")
        self.assertEqual(json.loads(row["artifacts"]), {"prepare": "prepare.json", "check": "check.json"})

    def test_incompatible_stages_rejected(self):
        q = Queue(self.path, stages=("a", "b"))
        q.close()
        with self.assertRaises(ValueError):
            Queue(self.path, stages=("b", "a"))

    def test_budget_resume(self):
        q = Queue(self.path, cap=5, stages=("a",))
        self.addCleanup(q.close)
        q.add("job")
        self.assertFalse(q.reserve(q.claim(), 6))
        self.assertEqual(q.status()[0]["state"], "budget_blocked")
        q.resume_budget()
        self.assertTrue(q.reserve(q.claim(), 5))

    def test_invalid_inputs(self):
        for stages in ((), ("a", "a"), "abc", ("bad name",)):
            with self.assertRaises(ValueError):
                Queue(self.path, stages=stages)
        q = Queue(self.path)
        self.addCleanup(q.close)
        with self.assertRaises(ValueError):
            q.add("../secret")
        with self.assertRaises(ValueError):
            q.claim(0)


if __name__ == "__main__":
    unittest.main()
