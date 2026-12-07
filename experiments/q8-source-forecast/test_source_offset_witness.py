import unittest

from source_offset_witness import offset_progress


def observation(tick, vertex, subtask, emitted, offered, attempt="0"):
    return {
        "elapsed_s": str(tick), "job": "job", "vertex": vertex, "subtask": str(subtask),
        "attempt": attempt, "start_epoch_ms": "1000", "worker": "worker",
        "observed_epoch": str(10 + tick), "q8NextOffset": str(emitted),
        "q8Offered": str(offered), "coverage": "observed",
    }


class OffsetWitnessTest(unittest.TestCase):
    def check(self, rows):
        return offset_progress(rows, start_tick=1, end_tick=3, job="job",
                               expected_subtasks={"source": 1})

    def test_zero_emitted_progress_is_distinct_from_an_incomplete_window(self):
        rows = [observation(1, "source", 0, 20, 30), observation(3, "source", 0, 20, 40)]
        actual = self.check(rows)
        self.assertEqual(actual["total_emitted_records_s"], 0)
        self.assertEqual(actual["total_offered_records"], 10)
        self.assertIsNone(self.check(rows[:1]))

    def test_cannot_compare_restored_attempts_or_regressed_offsets(self):
        first = observation(1, "source", 0, 20, 30)
        newer = observation(3, "source", 0, 25, 40, attempt="1")
        self.assertIsNone(self.check([first, newer]))
        self.assertIsNone(self.check([first, observation(3, "source", 0, 19, 40)]))

    def test_sums_independent_rates_over_each_subtasks_measured_time(self):
        first = observation(1, "source", 0, 20, 30)
        last = observation(3, "source", 0, 26, 40)
        last["observed_epoch"] = "14"
        self.assertEqual(self.check([first, last])["total_emitted_records_s"], 2)
