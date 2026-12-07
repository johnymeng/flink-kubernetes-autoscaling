import unittest

from forecast import SourceCounter, SourceFrame, forecast_sources


def stable_history(rates: dict[str, int], stop: int = 60) -> dict[int, SourceFrame]:
    return {
        second: SourceFrame(
            available_at=second + 0.5,
            allocation="first",
            sources={
                name: SourceCounter(second + 0.25, second * rate)
                for name, rate in rates.items()
            },
        )
        for second in range(stop + 1)
    }


class SourceForecastTest(unittest.TestCase):
    def test_estimates_each_source_and_sums_the_rates(self):
        frames = stable_history({"a": 200, "b": 3100, "c": 44})
        result = forecast_sources(frames, tick=60, issued_at=60.5,
                                  offered_rates={"a": 300, "b": 4000, "c": 100})
        self.assertEqual(result.per_source_records_s, {"a": 200, "b": 3100, "c": 44})
        self.assertEqual(result.join_records_s, 3344)

    def test_future_and_missing_sources_cannot_qualify(self):
        frames = stable_history({"a": 200})
        self.assertIsNone(forecast_sources(frames, tick=60, issued_at=60.1, offered_rates={"a": 300}))
        self.assertIsNone(forecast_sources(frames, tick=60, issued_at=60.5,
                                           offered_rates={"a": 300, "b": 400}))

    def test_allocation_change_or_counter_reset_requires_new_history(self):
        rates = {"a": 200}
        for new_frame in (
            SourceFrame(60.5, "new", {"a": SourceCounter(60.25, 12000)}),
            SourceFrame(60.5, "first", {"a": SourceCounter(60.25, 0)}),
        ):
            frames = stable_history(rates)
            frames[60] = new_frame
            self.assertIsNone(forecast_sources(frames, tick=60, issued_at=60.5, offered_rates=rates))

    def test_fresh_backlog_caps_release_and_stale_backlog_is_ignored(self):
        frames = stable_history({"a": 800})
        frames[60] = SourceFrame(60.5, "first", {"a": SourceCounter(60.25, 48000, 0, 60.5)})
        result = forecast_sources(frames, tick=60, issued_at=60.5, offered_rates={"a": 100})
        self.assertAlmostEqual(result.join_records_s, 100 + 100 / 15)
        frames[60] = SourceFrame(60.5, "first", {"a": SourceCounter(60.25, 48000, 0, 56.5)})
        self.assertEqual(forecast_sources(frames, tick=60, issued_at=60.5,
                                         offered_rates={"a": 100}).join_records_s, 800)

    def test_explicit_zero_remains_a_prediction(self):
        frames = stable_history({"a": 0})
        result = forecast_sources(frames, tick=60, issued_at=60.5,
                                  offered_rates={"a": 200}, baseline_join_records_s=100)
        self.assertEqual(result.per_source_records_s, {"a": 0})


if __name__ == "__main__":
    unittest.main()
