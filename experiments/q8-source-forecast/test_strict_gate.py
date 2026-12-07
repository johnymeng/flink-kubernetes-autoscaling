from decimal import Decimal
import unittest

from strict_gate import strict_check, summarize


class StrictGateTest(unittest.TestCase):
    def test_strictly_inside_both_sides_of_the_band(self):
        for estimate in ("95", "105", "94.999", "105.001"):
            self.assertFalse(strict_check("100", estimate)[0])
        for estimate in ("95.001", "104.999", "100"):
            self.assertTrue(strict_check("100", estimate)[0])

    def test_zero_actual_requires_exact_zero(self):
        self.assertTrue(strict_check("0", "0")[0])
        self.assertFalse(strict_check("0", "0.001")[0])

    def test_missing_and_invalid_predictions_fail(self):
        for estimate in ("", "NaN", "Infinity", "-1", None):
            self.assertFalse(strict_check("1", estimate)[0])
        self.assertFalse(strict_check(None, "0")[0])

    def test_missing_row_counts_against_the_expected_cohort(self):
        expected = {Decimal(1): {"actual": "100"}, Decimal(2): {"actual": "200"}}
        forecasts = {Decimal(1): {"source_sum": "101"}}
        result = summarize(expected, forecasts, "actual_join", "source_sum")
        self.assertEqual((result["predictions_required"], result["passed"], result["failed"]),
                         (2, 1, 1))
        self.assertEqual(result["missing_or_invalid"], 1)
