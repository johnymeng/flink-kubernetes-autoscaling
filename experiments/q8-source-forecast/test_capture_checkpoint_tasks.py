from concurrent.futures import ThreadPoolExecutor
import unittest

from capture_checkpoint_tasks import sample_checkpoint


class CheckpointCaptureTest(unittest.TestCase):
    def capture(self, before_start=1000, after_start=1000, detail=True):
        calls = []

        def get(path):
            calls.append(path)
            if path.endswith("/checkpoints"):
                value = {"history": [{"id": 50, "trigger_timestamp": 2000,
                                      "status": "IN_PROGRESS"}]}
            elif "subtasks" in path:
                value = {"subtasks": [{"index": 0, "status": "pending"}]} if detail else None
            else:
                value = {"parallelism": 1, "subtasks": [
                    {"subtask": 0, "attempt": 3, "start-time": before_start if len(calls) == 2
                     else after_start, "taskmanager-id": "workerA", "status": "RUNNING"}
                ]}
            return {"started_at": len(calls), "available_at": len(calls) + 0.25, "value": value}

        with ThreadPoolExecutor(max_workers=1) as pool:
            observed = sample_checkpoint(get, "job", ["join"], pool)
        return observed, calls

    def test_availability_is_the_bracket_end_not_the_detail_receipt(self):
        row, calls = self.capture()
        self.assertEqual(calls[2], "/jobs/job/checkpoints/details/50/subtasks/join")
        vertex = row["vertices"][0]
        self.assertEqual(vertex["status"], "observed")
        self.assertEqual(vertex["response_available_at"], 3.25)
        self.assertEqual(row["available_at"], 4.25)

    def test_rejects_attempt_turnover_during_checkpoint_read(self):
        row, _ = self.capture(after_start=3000)
        self.assertEqual(row["vertices"][0]["status"], "attempts_unconfirmed")

    def test_preexisting_checkpoint_does_not_qualify_for_new_attempt(self):
        row, _ = self.capture(before_start=3000, after_start=3000)
        self.assertEqual(row["vertices"][0]["status"], "checkpoint_predates_attempt")

    def test_marks_a_failed_checkpoint_detail_request(self):
        row, _ = self.capture(detail=False)
        self.assertEqual(row["vertices"][0]["status"], "checkpoint_detail_unavailable")
