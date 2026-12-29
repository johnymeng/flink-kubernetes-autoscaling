import copy
import csv
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from q8_model_forecast import (
    ATTEMPT_SAMPLES,
    FORECAST_SAMPLES,
    JOIN_RATE,
    PREDICTION,
    forecasts,
    pair,
    utc,
)
from run_nexmark import capture_q8_attempts

JOIN = "0123456789abcdef0123456789abcdef"
SOURCE = "0123456789abcdef0000000000000000"


class ForecastTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.run = Path(tmp.name)
        (self.run / ATTEMPT_SAMPLES).parent.mkdir()
        (self.run / "run.json").write_text(
            json.dumps(
                {
                    "run_id": "mock-q8",
                    "measurement_start_epoch": 100,
                    "duration_sec": 20,
                    "sample_interval_sec": 5,
                }
            )
        )
        (self.run / "samples.csv").write_text(
            "timestamp_epoch,source_records_per_second\n100,0\n105,20\n110,30\n115,40\n120,50\n"
        )

    def attempts(self, epoch="cache", execution="execution", attempt=0):
        return f"{epoch}/{execution}_{JOIN}_0_{attempt}"

    def sample(
        self,
        epoch,
        tick,
        count,
        *,
        managed=192,
        cache=96,
        cache_epoch="cache",
        execution="execution",
        attempt=0,
        worker="tm",
        complete=True,
    ):
        roster = {
            "subtask": 0,
            "attempt": attempt,
            "start-time": 1,
            "taskmanager-id": worker,
            "status": "RUNNING",
            "metrics": {
                "read-records": count,
                "read-records-complete": complete,
                "read-records-sample-time": round(epoch * 1000),
            },
        }
        return {
            "epoch": tick,
            "requested_epoch": tick,
            "state": "RUNNING",
            "job": "job",
            "joinVertex": JOIN,
            "vertices": {
                JOIN: {
                    "role": "join",
                    "responseEndEpoch": epoch,
                    "detail": {"parallelism": 1, "subtasks": [roster]},
                }
            },
            "cacheAccessSample": {
                "attempts": self.attempts(cache_epoch, execution, attempt),
                "uniformCacheBytesPerTask": cache,
            },
            "managedPerVertexBytes": {JOIN: managed},
        }

    def issue(self, epoch, *, vertex=JOIN, capacity=250, cache=96, attempts=None):
        return (
            f"{utc(epoch)} INFO A4S_MODEL vertex={vertex} parallelism=1 capacity={capacity} "
            f"legacyCapacity=200 accessesPerRecord=1.5 missFraction=.02 cacheBytesPerTask={cache} "
            f"attempts={attempts or self.attempts()}\n"
        )

    def read(self, name):
        with (self.run / name).open(newline="") as stream:
            return list(csv.DictReader(stream))

    def run_pair(self, samples, issues, horizon):
        (self.run / ATTEMPT_SAMPLES).write_text(
            "".join(json.dumps(sample) + "\n" for sample in samples)
        )
        log = self.run / "operator.log"
        log.write_text("".join(issues))
        pair(self.run, log, horizon)
        return self.read("model-forecast-pairs.csv")

    def test_kubernetes_timestamp_precision(self):
        log = self.run / "operator.log"
        log.write_text(
            "".join(
                self.issue(102).replace(utc(102), f"1970-01-01T00:01:42.{fraction}Z")
                for fraction in ("1", "123", "123456", "123456789")
            )
        )
        self.assertEqual(
            [entry["issue_epoch"] for entry in forecasts(log, 100, 120)],
            [102.1, 102.123, 102.123456, 102.123456],
        )

    def test_integrates_actual_counter_times_and_rejects_other_vertices(self):
        samples = [
            self.sample(*row)
            for row in [
                (100, 100, 0),
                (104, 105, 40),
                (109.5, 110, 150),
                (114, 115, 150),
                (120, 120, 150),
            ]
        ]
        pairs = self.run_pair(
            samples,
            [
                self.issue(102),
                self.issue(103, vertex=SOURCE),
                self.issue(109.5),
                self.issue(113),
            ],
            8,
        )
        self.assertEqual(
            [p["coverage"] for p in pairs], ["matched", "matched", "outside-run"]
        )
        self.assertEqual(
            [p["realized_join_records_s"] for p in pairs], ["16.25", "0.0", ""]
        )
        self.assertEqual(pairs[0]["issue_epoch"], "102.0")
        self.assertEqual(pairs[0]["covered_seconds"], "8.0")
        self.assertEqual(pairs[0]["allocated_managed_bytes_per_slot"], "192")
        derived = self.read(FORECAST_SAMPLES)
        self.assertEqual(
            [row[JOIN_RATE] for row in derived], ["", "10.0", "20.0", "0.0", "0.0"]
        )
        self.assertEqual(derived[0][PREDICTION], "250.0")
        self.assertEqual(derived[0]["source_records_per_second"], "0")

    def test_observed_transition_and_counter_errors_leave_rate_unavailable(self):
        cases = [
            {"managed": 256},
            {"cache": 128},
            {"cache_epoch": "other"},
            {"execution": "other"},
            {"attempt": 1},
            {"worker": "tm2"},
            {"complete": False},
            {"count": 90},
        ]
        for changed in cases:
            with self.subTest(changed=changed):
                after = {"count": 200, **changed}
                [result] = self.run_pair(
                    [
                        self.sample(100, 100, 0),
                        self.sample(105, 105, 100),
                        self.sample(110, 110, **after),
                    ],
                    [self.issue(101)],
                    8,
                )
                self.assertEqual(result["coverage"], "partial-or-changed-attempt")
                self.assertEqual(result["covered_seconds"], "4.0")
                self.assertEqual(result["realized_join_records_s"], "")

    def test_same_cached_batch_is_not_a_measured_idle_window(self):
        for stamps, label in [
            ([100000, 100000, 100000], "stale-counter"),
            ([99000, 98000, 97000], "stale-counter"),
            ([90000, 95000, 100000], "stale-counter"),
            ([None, None, None], "unverified-counter-freshness"),
            ([100000, 110000, 115000], "unverified-counter-freshness"),
        ]:
            with self.subTest(stamps=stamps):
                samples = [self.sample(t, t, 77) for t in (100, 105, 110)]
                for sample, stamp in zip(samples, stamps):
                    metrics = sample["vertices"][JOIN]["detail"]["subtasks"][0][
                        "metrics"
                    ]
                    if stamp is None:
                        del metrics["read-records-sample-time"]
                    else:
                        metrics["read-records-sample-time"] = stamp
                [result] = self.run_pair(samples, [self.issue(100)], 10)
                self.assertEqual(result["covered_seconds"], "0.0")
                self.assertEqual(result["realized_join_records_s"], "")
                self.assertEqual(result["coverage"], label)
                derived = self.read(FORECAST_SAMPLES)
                self.assertEqual(derived[1][JOIN_RATE], "")
                self.assertEqual(derived[1]["join_counter_coverage"], label)

    def test_fetch_times_determine_rate_and_window_end(self):
        samples = [self.sample(t, t, n) for t, n in [(100, 10), (105, 50), (110, 110)]]
        for sample, stamp in zip(samples, [99000, 103000, 109000]):
            sample["vertices"][JOIN]["detail"]["subtasks"][0]["metrics"][
                "read-records-sample-time"
            ] = stamp
        [result] = self.run_pair(samples, [self.issue(100)], 10)
        self.assertEqual(result["covered_seconds"], "9.0")
        self.assertEqual(result["realized_join_records_s"], "")
        self.assertEqual(
            [r[JOIN_RATE] for r in self.read(FORECAST_SAMPLES)][1:3], ["10.0", "10.0"]
        )

    def test_windows_before_first_or_after_last_verified_counter(self):
        samples = [self.sample(t, t, 77) for t in (100, 105, 110)]
        samples[0]["vertices"][JOIN]["detail"]["subtasks"][0]["metrics"][
            "read-records-sample-time"
        ] = None
        pairs = self.run_pair(samples, [self.issue(t) for t in (100, 105, 110)], 5)
        self.assertEqual(
            [(p["covered_seconds"], p["realized_join_records_s"]) for p in pairs],
            [("0.0", ""), ("5.0", "0.0"), ("0.0", "")],
        )

    def test_all_subtasks_must_supply_the_same_batch(self):
        samples = [self.sample(t, t, 77) for t in (100, 105, 110)]
        attempts = self.attempts() + f",cache/execution_{JOIN}_1_0"
        for sample in samples:
            detail = sample["vertices"][JOIN]["detail"]
            second = copy.deepcopy(detail["subtasks"][0])
            second["subtask"] = 1
            second["metrics"]["read-records-sample-time"] = 100000
            detail["subtasks"].append(second)
            detail["parallelism"] = 2
            sample["cacheAccessSample"]["attempts"] = attempts
        issue = self.issue(100, attempts=attempts).replace(
            "parallelism=1", "parallelism=2"
        )
        [result] = self.run_pair(samples, [issue], 10)
        self.assertEqual(result["covered_seconds"], "0.0")
        self.assertEqual(result["realized_join_records_s"], "")
        self.assertEqual(result["coverage"], "stale-counter")

    def test_skips_stale_counters_and_does_not_substitute_a_later_match(self):
        samples = [self.sample(100, 100, 0), self.sample(110, 110, 100)]
        pairs = self.run_pair(
            samples,
            [
                self.issue(98),
                self.issue(101),
                self.issue(108),
                self.issue(110, attempts=self.attempts(execution="wrong")),
            ],
            8,
        )
        self.assertEqual(
            [p["coverage"] for p in pairs],
            ["partial-or-changed-attempt", "unmatched-issue", "unmatched-issue"],
        )
        self.assertTrue(all(p["covered_seconds"] == "0.0" for p in pairs))
        self.assertEqual(self.read(FORECAST_SAMPLES)[2][JOIN_RATE], "")
        self.run_pair(samples, [], 8)
        self.assertEqual(self.read("model-forecast-pairs.csv"), [])
        self.assertTrue(all(not row[PREDICTION] for row in self.read(FORECAST_SAMPLES)))

    def test_observer_reads_counter_and_applied_profile_contracts(self):
        fixture = self.sample(100, 100, 0)
        rest = Mock()
        responses = {
            f"/jobs/job/vertices/{JOIN}": fixture["vertices"][JOIN]["detail"],
            f"/jobs/job/vertices/{JOIN}/a4s-metrics?get=cacheAccessSample": {
                "cacheAccessSample": fixture["cacheAccessSample"]
            },
            "/jobs/job/justin?include-applied-profile=true": {
                JOIN: {"appliedResourceProfile": {"managedMemory": {"bytes": 192}}}
            },
        }
        rest.get.side_effect = lambda path, _deadline: responses[path]
        job = {"jid": "job", "state": "RUNNING"}
        vertices = [
            {"id": SOURCE, "name": "Source: Person"},
            {"id": JOIN, "name": "Join"},
        ]
        captured = {"epoch": 100, "requested_epoch": 100}
        capture_q8_attempts(rest, job, vertices, 2, captured, a4s=True)
        self.assertEqual(captured["joinVertex"], JOIN)
        self.assertEqual(captured["managedPerVertexBytes"], {JOIN: 192})
        self.assertEqual(
            captured["vertices"][JOIN]["detail"], fixture["vertices"][JOIN]["detail"]
        )
        self.assertEqual(captured["cacheAccessSample"], fixture["cacheAccessSample"])


if __name__ == "__main__":
    unittest.main()
