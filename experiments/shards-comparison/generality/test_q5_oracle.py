import unittest
from q5_oracle import expected


class SlidingOracleTest(unittest.TestCase):
    def test_half_open_boundaries_negative_start_and_keys(self):
        self.assertEqual(set(expected(1, 3, 2, 2, 1)), {
            '-1000\t1000\t0\t1', '0\t2000\t0\t1', '0\t2000\t1\t1',
            '1000\t3000\t1\t1', '1000\t3000\t0\t1', '2000\t4000\t0\t1'})

    def test_each_bid_belongs_to_window_slide_windows(self):
        rows = list(expected(7, 4, 3, 6, 2))
        self.assertEqual(sum(int(row.split('\t')[3]) for row in rows), 7 * 4 * 3)

    def test_rate_step_changes_count_not_logical_time_windows(self):
        rows = set(expected(1, 4, 1, 2, 2, high_rate=3, step_seconds=2))
        self.assertEqual(rows, {'0\t2000\t0\t2', '2000\t4000\t0\t6'})
