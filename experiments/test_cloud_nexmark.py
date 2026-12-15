"""Check that standard experiment manifests retain their settings on every provider."""

import argparse
import json
import os
import re
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from cloud_profile import cloud_environment
from run_nexmark import MEMORY_GAUGES, prepare, source_rate, wait_until_ready

PROFILES = {
    "aws": ("bench.dkr.ecr.ca-central-1.amazonaws.com", "s3://bench"),
    "azure": ("bench.azurecr.io", "abfss://flink@bench.dfs.core.windows.net"),
    "gcp": ("us-docker.pkg.dev/project/bench", "gs://bench"),
}
RATES = {
    "q4": 40_000,
    "q8": 80_000,
    "q9": 40_000,
    "q18": 97_827,
    "q19": 59_783,
    "q20": 60_000,
}


class CloudNexmarkTest(unittest.TestCase):
    def test_standard_matrix(self):
        for provider, (registry, state) in PROFILES.items():
            for query, rate in RATES.items():
                for policy in ("a4s", "justin", "ds2"):
                    with self.subTest(provider=provider, query=query, policy=policy):
                        settings = {
                            "PATH": os.environ["PATH"],
                            "CLOUD_PROVIDER": provider,
                            "REGISTRY": registry,
                            "CLOUD_STATE_URI": state,
                            "CLOUD_Q8_IMAGE": f"{registry}/q8:timed",
                            "CLOUD_AZURE_WORKLOAD_IDENTITY": "true",
                            "CLOUD_ROCKSDB_HOST_PATH": "/mnt/run-owned/rocksdb",
                            "KAFKA_BOOTSTRAP": "cluster-broker.internal:9092",
                            "BOOTSTRAP_SERVERS": "producer-broker.internal:9094",
                            "TARGET_HOST": "ubuntu@producer.internal",
                            "TARGET_IP": "192.0.2.8",
                        }
                        args = argparse.Namespace(
                            query=query,
                            policy=policy,
                            run_id="cloud-test",
                            context="test",
                            namespace="nexmark",
                            duration_sec=600,
                            sample_interval_sec=5,
                            ready_timeout_sec=300,
                            checkpoint_interval="1m",
                            manifest=None,
                            tps=None,
                        )
                        with (
                            tempfile.TemporaryDirectory() as directory,
                            patch.dict(os.environ, settings, clear=True),
                        ):
                            manifest, env, run = prepare(args, Path(directory))

                        config = manifest["spec"]["flinkConfiguration"]
                        self.assertEqual(run["offered_rate"], rate)
                        self.assertEqual(run["provider"], provider)
                        self.assertEqual(manifest["metadata"]["namespace"], "nexmark")
                        self.assertTrue(
                            manifest["spec"]["image"].startswith(f"{registry}/")
                        )
                        self.assertEqual(
                            int(config["taskmanager.numberOfTaskSlots"]),
                            4 if query in {"q8", "q20"} else 8,
                        )
                        self.assertEqual(
                            config["metrics.fetcher.update-interval"], "1000"
                        )
                        self.assertEqual(
                            str(config.get("job.autoscaler.a4s.enabled", "false")),
                            str(policy == "a4s").lower(),
                        )
                        root = f"{state}/flink-state/runs/nexmark/cloud-test"
                        self.assertEqual(
                            config["state.checkpoints.dir"], f"{root}/checkpoints"
                        )
                        self.assertEqual(
                            config["state.savepoints.dir"], f"{root}/savepoints"
                        )
                        self.assertEqual(
                            config["high-availability.storageDir"], f"{root}/ha"
                        )
                        serialized = json.dumps(manifest)
                        self.assertNotRegex(
                            serialized, r"RENDER_[A-Z_]+|__[A-Z0-9_]+__"
                        )
                        self.assertNotIn("/mnt/experiments", serialized)
                        task_pod = manifest["spec"]["taskManager"]["podTemplate"][
                            "spec"
                        ]
                        self.assertEqual(
                            task_pod["nodeSelector"], {"workload": "flink"}
                        )
                        if provider == "azure":
                            self.assertEqual(
                                manifest["spec"]["podTemplate"]["metadata"]["labels"][
                                    "azure.workload.identity/use"
                                ],
                                "true",
                            )
                        if query == "q8":
                            self.assertRegex(
                                config["$internal.pipeline.job-id"],
                                re.compile(r"^[a-f0-9]{32}$"),
                            )
                            self.assertEqual(
                                config["taskmanager.memory.managed.size"], "768m"
                            )
                            self.assertIn(
                                "600:8889:31111", manifest["spec"]["job"]["args"]
                            )
                            self.assertIn("input_release_epoch", run)
                            self.assertIn("/mnt/run-owned/rocksdb", serialized)
                            self.assertNotIn("producer_host", run["workload"])
                        else:
                            self.assertEqual(
                                env["BOOTSTRAP_SERVERS"],
                                "producer-broker.internal:9094",
                            )
                            self.assertIn(
                                settings["KAFKA_BOOTSTRAP"],
                                manifest["spec"]["job"]["args"],
                            )
                            self.assertEqual(
                                config["job.autoscaler.checkpoint-rescale.enabled"],
                                "false",
                            )

    def test_invalid_cloud_input_fails_locally(self):
        with self.assertRaisesRegex(ValueError, "object-store URI"):
            cloud_environment(
                {"CLOUD_PROVIDER": "azure", "CLOUD_STATE_URI": "s3://bench"}, "q8"
            )
        with self.assertRaisesRegex(ValueError, "TARGET_HOST"):
            cloud_environment(
                {
                    "CLOUD_PROVIDER": "aws",
                    "CLOUD_STATE_URI": "s3://bench",
                    "REGISTRY": "registry.example",
                    "KAFKA_BOOTSTRAP": "broker:9092",
                },
                "q20",
            )

    def test_source_rate_requires_every_subtask_and_preserves_zero(self):
        sources = [
            {"id": stream, "parallelism": 2} for stream in ("persons", "auctions")
        ]
        meter = "numRecordsOutPerSecond"
        responses = {}
        for source, rate in zip(sources, (8889, 31111)):
            root = f"/jobs/q8/vertices/{source['id']}/subtasks"
            for index in range(2):
                responses[f"{root}/{index}/metrics"] = [{"id": meter, "value": rate}]
            # Flink can return a successful aggregate even with a missing subtask.
            responses[f"{root}/metrics"] = [{"id": meter, "sum": rate * 2}]
        rest = Mock()
        rest.get.side_effect = lambda path, deadline: responses[path.split("?")[0]]
        self.assertEqual(source_rate(rest, "q8", sources, 1), 80000)
        persons = "/jobs/q8/vertices/persons/subtasks"
        responses[f"{persons}/metrics"][0]["sum"] = 8889
        for missing in (
            [],
            [{"id": meter, "value": "NaN"}],
            [{"id": meter, "value": -1}],
        ):
            responses[f"{persons}/1/metrics"] = missing
            with self.assertLogs(level="WARNING") as warnings:
                self.assertIsNone(source_rate(rest, "q8", sources, 1))
            self.assertIn("persons/subtasks/1", warnings.output[0])
        responses[f"{persons}/1/metrics"] = [{"id": meter, "value": "0"}]
        self.assertEqual(source_rate(rest, "q8", sources, 1), 71111)

    def test_q8_requires_zero_pre_release_output_in_job_details(self):
        sources = [
            {
                "id": stream,
                "name": f"Source: {stream}",
                "parallelism": 2,
                "tasks": {"RUNNING": 2},
                "metrics": {"write-records": 0, "write-records-complete": True},
            }
            for stream in ("persons", "auctions")
        ]
        join = {"id": "join", "name": "Join", "parallelism": 1, "tasks": {"RUNNING": 1}}
        workers = [
            {"id": name, "slotsNumber": 4, "freeSlots": free}
            for name, free in (("worker-a", 0), ("worker-b", 3))
        ]
        responses = {
            "/jobs/overview": {
                "jobs": [{"jid": "q8", "name": "Nexmark Query8", "state": "RUNNING"}]
            },
            "/jobs/q8": {"vertices": [*sources, join]},
            "/taskmanagers": {"taskmanagers": workers},
        }
        for worker in workers:
            responses[f"/taskmanagers/{worker['id']}/metrics"] = [
                {"id": MEMORY_GAUGES[1], "value": str(768 * 1024**2)}
            ]
        for source in sources:
            for index in range(source["parallelism"]):
                responses[
                    f"/jobs/q8/vertices/{source['id']}/subtasks/{index}/metrics"
                ] = [{"id": "numRecordsOutPerSecond", "value": "0"}]
        rest = Mock()
        rest.get.side_effect = lambda path, _deadline: responses[path.split("?")[0]]
        spec = {"job_name": "Nexmark Query8", "query": "q8", "input_release_epoch": 1.0}
        config = {"job.autoscaler.vertex.exclude.ids": "persons;auctions"}
        wait_until_ready(rest, spec, config, 1)
        sources[0]["metrics"]["write-records"] = 1
        with self.assertRaisesRegex(
            RuntimeError, "emitted records before the timed release"
        ):
            wait_until_ready(rest, spec, config, 1)


if __name__ == "__main__":
    unittest.main()
