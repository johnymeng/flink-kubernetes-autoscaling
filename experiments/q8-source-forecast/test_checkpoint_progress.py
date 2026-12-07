import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from checkpoint_progress import load_progress, load_work


class CheckpointProgressTest(unittest.TestCase):
    def test_counts_only_acknowledgements_visible_when_captured(self):
        details = {"subtasks": [
            {"index": 0, "status": "completed", "ack_timestamp": 4000},
            {"index": 1, "status": "pending"},
            {"index": 2, "status": "completed", "ack_timestamp": 6000},
            {"index": 3, "status": "completed", "ack_timestamp": 4500, "aborted": True},
        ]}
        sample = {
            "job": "job", "checkpoint_triggered_ms": 3000, "available_at": 5,
            "vertices": [
                {"vertex": "join", "status": "observed", "detail": details,
                 "attempts_after": [(i, 0, 1000, "worker") for i in range(4)]},
                {"vertex": "person", "status": "attempts_unconfirmed"},
            ],
        }
        with TemporaryDirectory() as temporary:
            path = Path(temporary) / "checkpoints.jsonl"
            path.write_text(json.dumps(sample) + "\n")
            history = load_progress(path, "job")
            self.assertEqual(history[3][0].counts, {"join": (1, 4)})
            self.assertEqual(history[3][0].available_at, 5)
            self.assertEqual(load_progress(path, "other"), {})

    def test_checkpoint_work_requires_every_task_and_keeps_the_first_receipt(self):
        complete = {"index": 0, "status": "completed", "ack_timestamp": 4100,
                    "checkpoint": {"sync": 800, "async": 2000}, "alignment": {"duration": 40},
                    "state_size": 9_000_000}
        sample = {
            "job": "job", "checkpoint_triggered_ms": 3000, "available_at": 5,
            "checkpoint_status": "COMPLETED",
            "vertices": [
                {"vertex": "join", "status": "observed", "detail": {"subtasks": [complete]},
                 "attempts_after": [(0, 0, 1000, "worker")]},
            ],
        }
        with TemporaryDirectory() as temporary:
            path = Path(temporary) / "checkpoints.jsonl"
            incomplete = {**sample, "available_at": 4}
            later = {**sample, "available_at": 6}
            path.write_text("\n".join(json.dumps(r) for r in (incomplete, sample, later)))
            work, = load_work(path, "job")
            self.assertEqual((work.triggered_at, work.available_at), (3, 5))
            self.assertEqual((work.sync_seconds, work.async_seconds), (0.8, 2))
            self.assertEqual((work.alignment_seconds, work.state_bytes), (0.04, 9_000_000))
