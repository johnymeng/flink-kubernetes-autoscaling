#!/usr/bin/env python3
"""Run a timed, autoscaled Nexmark benchmark and render its measurements."""

from __future__ import annotations

import argparse
import csv
import fcntl
import hashlib
import importlib
import json
import logging
import math
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack
from functools import partial
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen
from uuid import uuid4

import yaml
from cloud_profile import apply_cloud_profile, cloud_environment
from q8_model_forecast import ATTEMPT_SAMPLES, pair

EXPERIMENTS = Path(__file__).resolve().parent
REPO = EXPERIMENTS.parent
CHECKPOINT = EXPERIMENTS / "1729-checkpoint-aware-rescaling"
KAFKA = EXPERIMENTS / "1724-kafka-q20-unique/external-kafka/run"
QUERIES = ("q4", "q8", "q9", "q18", "q19", "q20")
Q8_ENTRY_CLASS = "be.uclouvain.gepiciad.nexmark.Query8"
OWNERSHIP = "benchmark.flink/runner-token"
MEMORY_GAUGES = (
    "Status.Flink.Memory.Managed.Used",
    "Status.Flink.Memory.Managed.Total",
)
METRICS = (
    "source_records_per_second",
    "total_managed_memory_used_bytes",
    "total_managed_memory_total_bytes",
    "task_slots_used",
)
SAMPLE_ERRORS = (OSError, ValueError, KeyError)
TERMINAL = {"FAILED", "FINISHED", "CANCELED", "SUSPENDED"}


def command(*args, env=None, timeout=30):
    result = subprocess.run(
        args,
        cwd=REPO,
        env=env,
        timeout=timeout,
        capture_output=True,
        text=True,
    )
    if result.returncode:
        raise RuntimeError(
            f"{args[0]} {args[1]} failed: {result.stderr.strip() or result.stdout.strip()}"
        )
    return result.stdout


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def kafka_environment(args, environ):
    env = dict(
        environ,
        QUERY=args.query,
        POLICY=args.policy,
        RUN_ID=args.run_id,
        EXPERIMENT_PROFILE="paper",
        CHECKPOINT_RESCALE="false",
        CHECKPOINT_INTERVAL=args.checkpoint_interval,
    )
    # Read the same default rates and environment as the existing checkpoint runner.
    loaded = command(
        "bash",
        "-c",
        'set -e; source "$1" >&2; env -0',
        "run-env",
        str(CHECKPOINT / "run-env.sh"),
        env=env,
    )
    env = dict(item.split("=", 1) for item in loaded.split("\0") if item)
    rate = args.tps if args.tps is not None else int(env["TPS"])
    # Leave enough events for the full measurement and producer startup.
    env.update(
        TPS=str(rate),
        EVENTS=str(rate * (args.duration_sec + 60)),
        MAX_EMIT_SPEED="false",
        FIRST_EVENT_ID="1",
        QUERY_NAME="insert_kafka_unique",
        CONTAINER_NAME=f"nexmark-{args.run_id}",
        JOB_NAME=f"producer-{args.run_id}",
    )
    return env, rate


def q8_manifest(args, rate, release_epoch):
    template = args.manifest or REPO / "docs/q8-datastream-reference.json"
    manifest = yaml.safe_load(
        template.read_text(encoding="utf-8").replace("__RUN_ID__", args.run_id)
    )
    if (
        manifest.get("kind") != "FlinkDeployment"
        or manifest["spec"]["job"].get("entryClass") != Q8_ENTRY_CLASS
    ):
        raise ValueError(
            "Q8 requires a FlinkDeployment for the Nexmark Query8 DataStream entry class"
        )
    job = manifest["spec"]["job"]
    # Two subtasks per source at the archived Person:Auction ratio of 2:7.
    per_pair = rate // 2
    person = (per_pair * 2 + 4) // 9
    auction = per_pair - person
    if rate % 2 or not 0 < person <= 2**31 - 1 or not 0 < auction <= 2**31 - 1:
        raise ValueError(
            "Q8 requires an even rate that yields positive Java int rates for both sources"
        )
    replaced = {
        "person-srcRate": person,
        "auction-srcRate": auction,
        "p-person-source": 2,
        "p-auction-source": 2,
        "q8-input-plan": f"{args.duration_sec}:{person}:{auction}"
        if release_epoch
        else None,
        "q8-release-epoch-ms": round(release_epoch * 1000) if release_epoch else None,
    }
    previous = list(job.get("args", []))
    new_args = []
    while previous:
        key = previous.pop(0)
        if key.startswith("--") and key[2:] in replaced:
            if previous and not previous[0].startswith("--"):
                previous.pop(0)
        else:
            new_args.append(key)
    for key, value in replaced.items():
        if value is not None:
            new_args.extend((f"--{key}", str(value)))
    job["args"] = new_args
    if job.get("initialSavepointPath"):
        raise ValueError("Use a fresh Q8 manifest without initialSavepointPath")
    config = manifest["spec"]["flinkConfiguration"]
    if config.get("$internal.pipeline.job-id") == "RENDER_JOB_ID":
        config["$internal.pipeline.job-id"] = uuid4().hex
    if (
        str(
            config.get("job.autoscaler.checkpoint-rescale.producer-pause.enabled")
        ).lower()
        == "true"
    ):
        raise ValueError(
            "The DataStream Q8 manifest must run without a Kafka producer pause gate"
        )
    config["job.autoscaler.a4s.enabled"] = str(args.policy == "a4s").lower()
    config["job.autoscaler.justin.enabled"] = str(args.policy != "ds2").lower()
    return manifest, {
        "person_rate_per_subtask": person,
        "auction_rate_per_subtask": auction,
        "subtasks_per_source": 2,
    }


def prepare(args, directory):
    env = cloud_environment(os.environ, args.query)
    provider = env.get("CLOUD_PROVIDER", "lab")
    release_epoch = None
    if args.query == "q8":
        if provider != "lab":
            release_epoch = (
                int(time.time() * 1000 + (args.ready_timeout_sec + 15) * 1000) / 1000
            )
        rate = 80_000 if args.tps is None else args.tps
        manifest, workload = q8_manifest(args, rate, release_epoch)
        job_name = "Nexmark Query8"
        unit = "DataStream person and auction records/s"
    else:
        env, rate = kafka_environment(args, env)
        rendered = directory / "deployment.yaml"
        command("bash", str(CHECKPOINT / "render-job.sh"), str(rendered), env=env)
        manifest = yaml.safe_load(rendered.read_text(encoding="utf-8"))
        workload = {
            "event_limit": int(env["EVENTS"]),
            "producer_host": env["TARGET_HOST"],
            "producer_parallelism": int(env["PARALLELISM"]),
            "checkpoint_interval": args.checkpoint_interval,
        }
        job_name = env["EXPECTED_JOB_NAME"]
        unit = "mixed Nexmark producer events/s"
    metadata = manifest["metadata"]
    if provider != "lab":
        if metadata.get("namespace") == "RENDER_NAMESPACE":
            del metadata["namespace"]
        manifest["metadata"].get("labels", {}).pop("a4s-pr2-run", None)
        apply_cloud_profile(manifest, env, args)
    if metadata.get("namespace") not in (None, args.namespace):
        raise ValueError("The manifest namespace must match --namespace")
    metadata["namespace"] = args.namespace
    metadata.setdefault("annotations", {})[OWNERSHIP] = uuid4().hex
    config = manifest["spec"]["flinkConfiguration"]
    config.update(
        {"job.autoscaler.enabled": "true", "job.autoscaler.scaling.enabled": "true"}
    )
    manifest["spec"]["job"]["state"] = "running"
    (directory / "deployment.yaml").write_text(
        yaml.safe_dump(manifest, sort_keys=False), encoding="utf-8"
    )
    spec = {
        "run_id": args.run_id,
        "query": args.query,
        "policy": args.policy,
        "job_name": job_name,
        "provider": provider,
        "context": args.context,
        "namespace": args.namespace,
        "image": manifest["spec"]["image"],
        "duration_sec": args.duration_sec,
        "sample_interval_sec": args.sample_interval_sec,
        "offered_rate": rate,
        "offered_rate_unit": unit,
        "workload": workload,
        "source_rate_basis": "Sum of source vertex numRecordsOutPerSecond meters",
    }
    if release_epoch:
        spec["input_release_epoch"] = release_epoch
    try:
        spec["source_revision"] = command("git", "rev-parse", "HEAD").strip()
    except (RuntimeError, OSError, subprocess.TimeoutExpired):
        spec["source_revision"] = None
    return manifest, env, spec


class FlinkRest:
    def __init__(self, kubectl, deployment, directory, env):
        self.kubectl = kubectl
        self.deployment = deployment
        self.directory = directory
        self.env = env
        self.process = None
        self.port = None

    def close(self):
        if self.process and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()

    def get(self, path, deadline):
        if self.process is None or self.process.poll() is not None:
            self.port = None
            self.log = self.directory / "flink-port-forward.log"
            with self.log.open("w", encoding="utf-8") as log:
                self.process = subprocess.Popen(
                    [
                        *self.kubectl,
                        "port-forward",
                        "--address",
                        "127.0.0.1",
                        f"svc/{self.deployment}-rest",
                        ":8081",
                    ],
                    env=self.env,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                )
        if self.port is None:
            match = re.search(
                r"Forwarding from 127\.0\.0\.1:(\d+)", self.log.read_text()
            )
            if not match:
                raise OSError("Waiting for the Flink REST port-forward")
            self.port = int(match[1])
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Sampling deadline expired")
        with urlopen(
            f"http://127.0.0.1:{self.port}{path}", timeout=min(remaining, 2)
        ) as response:
            return json.load(response)


def active_job(rest, name, deadline):
    jobs = [
        job
        for job in rest.get("/jobs/overview", deadline)["jobs"]
        if job["name"] == name
    ]
    active = [job for job in jobs if job["state"] not in TERMINAL]
    if len(active) > 1:
        raise RuntimeError(f"Multiple active jobs named {name}")
    return (
        active[0]
        if active
        else max(jobs, key=lambda job: job.get("start-time", 0), default=None)
    )


def source_vertices(detail):
    return [
        vertex for vertex in detail["vertices"] if "source:" in vertex["name"].lower()
    ]


def metric_values(rest, path, names, deadline):
    params = {"get": ",".join(names)}
    try:
        response = rest.get(f"{path}?{urlencode(params)}", deadline)
    except SAMPLE_ERRORS:
        return {}
    values = {}
    for metric in response:
        try:
            value = float(metric["value"])
            if math.isfinite(value):
                values[metric["id"]] = value
        except (KeyError, TypeError, ValueError):
            continue
    return values


def total(values):
    return (
        sum(values) if values and all(value is not None for value in values) else None
    )


def source_rate(rest, job_id, sources, deadline):
    meter = "numRecordsOutPerSecond"
    # Flink's aggregate endpoint silently omits subtasks with missing meters.
    rates = []
    for source in sources:
        if source["parallelism"] <= 0:
            return None
        for index in range(source["parallelism"]):
            path = f"/jobs/{job_id}/vertices/{source['id']}/subtasks/{index}/metrics"
            rate = metric_values(rest, path, (meter,), deadline).get(meter)
            if rate is None or rate < 0:
                logging.warning(
                    "Missing or invalid %s at %s, omitting source total", meter, path
                )
                return None
            rates.append(rate)
    return total(rates)


def q8_ready_for_release(rest, job_id, vertices, sources, deadline):
    if not all(source["metrics"].get("write-records-complete") for source in sources):
        return False
    if any(source["metrics"]["write-records"] for source in sources):
        raise RuntimeError("The Q8 image emitted records before the timed release")
    workers = rest.get("/taskmanagers", deadline)["taskmanagers"]
    slots = sum(worker["slotsNumber"] - worker["freeSlots"] for worker in workers)
    if (
        slots != 5
        or len(workers) != 2
        or len(vertices) != 3
        or sum(v["parallelism"] for v in vertices) != 5
        or any(worker["slotsNumber"] != 4 for worker in workers)
    ):
        return False
    return (
        all(
            metric_values(
                rest,
                f"/taskmanagers/{worker['id']}/metrics",
                (MEMORY_GAUGES[1],),
                deadline,
            ).get(MEMORY_GAUGES[1])
            == 768 * 1024**2
            for worker in workers
        )
        and source_rate(rest, job_id, sources, deadline) is not None
    )


def wait_until_ready(rest, spec, config, timeout):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            job = active_job(rest, spec["job_name"], deadline)
            if job and job["state"] == "RUNNING":
                detail = rest.get(f"/jobs/{job['jid']}", deadline)
                vertices = detail["vertices"]
                sources = source_vertices(detail)
                if sources and all(
                    v["tasks"]["RUNNING"] == v["parallelism"] for v in vertices
                ):
                    if spec["query"] == "q8":
                        excluded = config.get(
                            "job.autoscaler.vertex.exclude.ids", ""
                        ).split(";")
                        if len(sources) != 2 or any(
                            v["id"] not in excluded or v["parallelism"] != 2
                            for v in sources
                        ):
                            raise RuntimeError(
                                "Q8 requires both two-subtask source vertices excluded from scaling"
                            )
                    if "input_release_epoch" in spec:
                        if q8_ready_for_release(
                            rest, job["jid"], vertices, sources, deadline
                        ):
                            return
                    elif source_rate(rest, job["jid"], sources, deadline) is not None:
                        return
        except SAMPLE_ERRORS as exc:
            last_error = exc
        time.sleep(1)
    raise RuntimeError(
        f"{spec['job_name']} and its source metrics were not ready within {timeout}s"
    ) from last_error


def capture_q8_attempts(rest, job, vertices, deadline, observation, a4s):
    if job["state"] != "RUNNING":
        return
    source_ids = {vertex["id"] for vertex in source_vertices({"vertices": vertices})}
    joins = [vertex["id"] for vertex in vertices if vertex["id"] not in source_ids]
    if len(joins) != 1:
        return
    vertex = joins[0]
    path = f"/jobs/{job['jid']}"
    vertex_path = f"{path}/vertices/{vertex}"
    observation.update(job=job["jid"], state=job["state"], joinVertex=vertex)
    try:
        detail = rest.get(vertex_path, deadline)
        observation["vertices"] = {
            vertex: {"role": "join", "detail": detail, "responseEndEpoch": time.time()}
        }
    except SAMPLE_ERRORS as exc:
        observation["detailError"] = str(exc)
        return
    if not a4s:
        return
    try:
        native = rest.get(f"{vertex_path}/a4s-metrics?get=cacheAccessSample", deadline)
        observation["cacheAccessSample"] = native.get("cacheAccessSample")
    except SAMPLE_ERRORS as exc:
        observation["nativeError"] = str(exc)
    try:
        profiles = rest.get(f"{path}/justin?include-applied-profile=true", deadline)
        applied = (profiles.get(vertex) or {}).get("appliedResourceProfile") or {}
        observation["managedPerVertexBytes"] = {
            vertex: (applied.get("managedMemory") or {}).get("bytes")
        }
    except SAMPLE_ERRORS as exc:
        observation["profileError"] = str(exc)


def capture(rest, spec, deadline, observation=None):
    values = dict.fromkeys(METRICS)
    job = active_job(rest, spec["job_name"], deadline)
    if job and job["state"] not in TERMINAL:
        detail = rest.get(f"/jobs/{job['jid']}", deadline)
        values[METRICS[0]] = source_rate(
            rest, job["jid"], source_vertices(detail), deadline
        )
    workers = rest.get("/taskmanagers", deadline)["taskmanagers"]
    values["task_slots_used"] = sum(
        worker["slotsNumber"] - worker["freeSlots"] for worker in workers
    )
    memory = [
        metric_values(
            rest, f"/taskmanagers/{worker['id']}/metrics", MEMORY_GAUGES, deadline
        )
        for worker in workers
    ]
    for key, gauge in zip(METRICS[1:3], MEMORY_GAUGES):
        values[key] = total([worker.get(gauge) for worker in memory]) if workers else 0
    if job and job["state"] == "RUNNING" and observation is not None:
        capture_q8_attempts(
            rest,
            job,
            detail["vertices"],
            deadline,
            observation,
            spec["policy"] == "a4s",
        )
    return values, job


def sample(rest, spec, directory):
    now = time.time()
    origin = spec.get("input_release_epoch", now)
    start = time.monotonic() + (origin - now)
    duration = spec["duration_sec"]
    interval = spec["sample_interval_sec"]
    spec.update(
        measurement_start_epoch=origin, measurement_cutoff_epoch=origin + duration
    )
    write_json(directory / "run.json", spec)
    coverage = dict.fromkeys(METRICS, 0)
    source_peak = None
    last_job = None
    with ExitStack() as files:
        stream = files.enter_context(
            (directory / "samples.csv").open("w", newline="", encoding="utf-8")
        )
        timeline = files.enter_context(
            (directory / "job-timeline.jsonl").open("w", encoding="utf-8")
        )
        attempts = None
        if spec["query"] == "q8":
            raw_path = directory / ATTEMPT_SAMPLES
            raw_path.parent.mkdir(exist_ok=True)
            attempts = files.enter_context(raw_path.open("w", encoding="utf-8"))
        writer = csv.DictWriter(stream, ("timestamp_epoch", *METRICS))
        writer.writeheader()
        ticks = list(range(0, duration, interval))
        if "input_release_epoch" in spec:
            ticks.append(duration)
        for elapsed in ticks:
            target = start + elapsed
            time.sleep(max(0, target - time.monotonic()))
            observation = (
                {"epoch": time.time(), "requested_epoch": origin + elapsed}
                if attempts
                else None
            )
            try:
                deadline = (
                    target + 2
                    if elapsed == duration
                    else min(target + interval, start + duration)
                )
                values, job = capture(rest, spec, deadline, observation)
                if job:
                    last_job = job
                timeline.write(json.dumps({"elapsed_sec": elapsed, "job": job}) + "\n")
            except SAMPLE_ERRORS as exc:
                values = dict.fromkeys(METRICS)
                timeline.write(
                    json.dumps({"elapsed_sec": elapsed, "error": str(exc)}) + "\n"
                )
            for key, value in values.items():
                coverage[key] += value is not None
            if (source := values[METRICS[0]]) is not None:
                source_peak = (
                    source if source_peak is None else max(source_peak, source)
                )
            writer.writerow({"timestamp_epoch": origin + elapsed, **values})
            stream.flush()
            timeline.flush()
            if attempts:
                attempts.write(json.dumps(observation) + "\n")
                attempts.flush()
        time.sleep(max(0, start + duration - time.monotonic()))
    spec.update(source_peak_records_per_sec=source_peak, samples_with_data=coverage)
    if not source_peak or not all(coverage.values()):
        raise RuntimeError(
            "The measurement had no source progress or an entirely missing metric"
        )
    if last_job and last_job["state"] in TERMINAL:
        raise RuntimeError(
            f"The last observed Flink job ended in state {last_job['state']} before cutoff"
        )


def delete_owned(kubectl, manifest_path, deployment, token):
    raw = kubectl(
        "get", "flinkdeployment", deployment, "--ignore-not-found", "-o", "json"
    )
    if (
        raw
        and json.loads(raw)["metadata"].get("annotations", {}).get(OWNERSHIP) == token
    ):
        kubectl(
            "delete", "-f", str(manifest_path), "--wait", "--timeout=90s", timeout=100
        )


def live_run(args, directory, manifest, env, spec):
    kubectl_args = ["kubectl", "--context", args.context, "--namespace", args.namespace]
    kubectl = partial(command, *kubectl_args, env=env)
    deployment = manifest["metadata"]["name"]
    manifest_path = directory / "deployment.yaml"
    token = manifest["metadata"]["annotations"][OWNERSHIP]
    rest = FlinkRest(kubectl_args, deployment, directory, env)
    producer = KAFKA / "manage-standalone-producer.sh"
    kafka = args.query != "q8"
    # The historical Kafka workload uses fixed topics, so serialize local runs on the broker.
    lock_key = (
        env["KAFKA_BOOTSTRAP"]
        if kafka and spec["provider"] != "lab"
        else f"{env.get('TARGET_IP')}:{env.get('KAFKA_PORT', '9092')}"
    )
    lock_path = Path(tempfile.gettempdir()) / (
        "nexmark-" + hashlib.sha256(lock_key.encode()).hexdigest() + ".lock"
    )
    lock = lock_path.open("a") if kafka else None
    created = False
    producer_started = False
    try:
        if lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        kubectl("get", "namespace", args.namespace)
        kubectl("get", "serviceaccount", manifest["spec"]["serviceAccount"])
        existing = kubectl(
            "get", "pods,services", "-l", f"app={deployment}", "-o", "name"
        )
        if existing.strip():
            raise RuntimeError(
                f"Conflicting resources in {args.namespace}: {existing.strip()}"
            )
        kubectl("create", "--dry-run=server", "-f", str(manifest_path))
        if kafka and args.reset_kafka:
            broker_env = env.copy()
            broker_env.pop("CONTAINER_NAME")
            command(
                str(KAFKA / "manage-external-kafka.sh"),
                "reset",
                env=broker_env,
                timeout=240,
            )
        created = True
        kubectl("create", "-f", str(manifest_path))
        ready_timeout = args.ready_timeout_sec
        if "input_release_epoch" in spec:
            ready_timeout = min(
                ready_timeout, spec["input_release_epoch"] - time.time() - 1
            )
        wait_until_ready(
            rest, spec, manifest["spec"]["flinkConfiguration"], ready_timeout
        )
        print(f"{spec['job_name']} is running with source metrics", flush=True)
        if "input_release_epoch" in spec:
            # Check the generators again just before the scheduled release.
            until_release = spec["input_release_epoch"] - time.time()
            time.sleep(max(0, until_release - 5))
            wait_until_ready(
                rest,
                spec,
                manifest["spec"]["flinkConfiguration"],
                min(4, spec["input_release_epoch"] - time.time() - 0.5),
            )
        if kafka:
            # Only clean up a producer that carries this run's ownership token.
            env["NEXMARK_RUN_TOKEN"] = token
            producer_started = True
            (directory / "producer-start.log").write_text(
                command(str(producer), "start-new", env=env, timeout=300),
                encoding="utf-8",
            )
        print(
            f"Sampling for {spec['duration_sec']}s at {spec['sample_interval_sec']}s intervals",
            flush=True,
        )
        sample(rest, spec, directory)
    finally:
        cleanup_errors = []
        if created:
            for kind, name in (
                ("flinkdeployment", deployment),
                ("configmap", f"autoscaler-{deployment}"),
            ):
                try:
                    data = kubectl(
                        "get", kind, name, "--ignore-not-found", "-o", "json"
                    )
                    if data:
                        (directory / f"final-{kind}.json").write_text(
                            data, encoding="utf-8"
                        )
                except (RuntimeError, OSError, subprocess.TimeoutExpired) as exc:
                    print(f"Could not capture {kind}: {exc}", file=sys.stderr)
        rest.close()
        if producer_started:
            try:
                command(str(producer), "stop-owned", env=env, timeout=60)
            except (RuntimeError, OSError, subprocess.TimeoutExpired) as exc:
                cleanup_errors.append(str(exc))
        if created:
            try:
                delete_owned(kubectl, manifest_path, deployment, token)
            except (RuntimeError, OSError, subprocess.TimeoutExpired) as exc:
                cleanup_errors.append(str(exc))
        if lock:
            lock.close()
        if cleanup_errors:
            spec["cleanup_errors"] = cleanup_errors
            if sys.exc_info()[0] is None:
                raise RuntimeError("Cleanup failed: " + "; ".join(cleanup_errors))
            print("Cleanup failed: " + "; ".join(cleanup_errors), file=sys.stderr)


def positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be positive")
    return number


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--query", required=True, choices=QUERIES)
    parser.add_argument("--policy", default="a4s", choices=("a4s", "ds2", "justin"))
    parser.add_argument("--run-id", required=True)
    parser.add_argument(
        "--namespace",
        required=True,
        help="Dedicated namespace watched by the selected operator",
    )
    parser.add_argument(
        "--context", help="Explicit kubeconfig context (required for live runs)"
    )
    parser.add_argument(
        "--manifest", type=Path, help="Pinned Q8 DataStream FlinkDeployment template"
    )
    parser.add_argument(
        "--tps", type=positive, help="Offered rate override for the query"
    )
    parser.add_argument("--duration-sec", type=positive, default=600)
    parser.add_argument("--sample-interval-sec", type=positive, default=5)
    parser.add_argument("--ready-timeout-sec", type=positive, default=300)
    parser.add_argument(
        "--checkpoint-interval", default="1m", help="Kafka periodic checkpoint interval"
    )
    parser.add_argument(
        "--results-root", type=Path, default=EXPERIMENTS / "standard-nexmark/results"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Write the effective manifest and run plan locally",
    )
    broker = parser.add_mutually_exclusive_group()
    broker.add_argument(
        "--reset-kafka",
        action="store_true",
        help="Clear and recreate the dedicated Kafka broker data",
    )
    broker.add_argument(
        "--prepared-kafka",
        action="store_true",
        help="Use an already empty, dedicated Kafka broker",
    )
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", args.run_id):
        parser.error(
            "--run-id must be 1–63 lowercase letters, digits, or hyphens and start with a letter or digit"
        )
    if not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", args.namespace):
        parser.error("--namespace must be a Kubernetes namespace name")
    if args.duration_sec <= args.sample_interval_sec:
        parser.error("--duration-sec must exceed --sample-interval-sec")
    if not re.fullmatch(r"[1-9][0-9]* ?(?:ms|s|m|h|d)", args.checkpoint_interval):
        parser.error(
            "--checkpoint-interval must be a positive Flink duration such as 30s or 1m"
        )
    cloud = os.environ.get("CLOUD_PROVIDER", "lab") != "lab"
    if args.manifest and args.query != "q8":
        parser.error("--manifest is only accepted for Q8")
    if args.query == "q8" and not cloud and not args.manifest:
        parser.error("--manifest is required for the lab Q8 run")
    if cloud and args.duration_sec > 600:
        parser.error("Cloud experiment duration must be at most 600 seconds")
    if cloud and args.reset_kafka:
        parser.error(
            "Cloud Kafka runs use --prepared-kafka on a dedicated, empty broker"
        )
    if cloud and not args.dry_run and not os.environ.get("KUBECONFIG"):
        parser.error("Set KUBECONFIG to the selected cloud cluster")
    if args.query == "q8" and (args.reset_kafka or args.prepared_kafka):
        parser.error("Q8 is a DataStream workload without a Kafka broker")
    if not args.dry_run and not args.context:
        parser.error("--context is required for a live run")
    if (
        not args.dry_run
        and args.query != "q8"
        and not (args.prepared_kafka or args.reset_kafka)
    ):
        parser.error("Kafka runs require --prepared-kafka or --reset-kafka")

    directory = args.results_root.resolve() / args.query / args.run_id
    directory.mkdir(parents=True)
    manifest, env, spec = prepare(args, directory)
    spec["status"] = "dry-run" if args.dry_run else "running"
    write_json(directory / "run.json", spec)
    print(
        f"{args.query} {args.policy}: {spec['offered_rate']} {spec['offered_rate_unit']}; {directory}",
        flush=True,
    )
    if args.dry_run:
        return

    try:
        importlib.import_module("matplotlib")

        live_run(args, directory, manifest, env, spec)
        spec["status"] = "measured"
    except (Exception, KeyboardInterrupt) as exc:
        spec.update(status="failed", error=str(exc) or type(exc).__name__)
        raise
    finally:
        if (directory / "samples.csv").is_file():
            try:
                if (directory / ATTEMPT_SAMPLES).is_file():
                    pair(directory, None, 60)
                target = (
                    ["--throughput-target", str(spec["offered_rate"])]
                    if args.query == "q8"
                    else []
                )
                print(
                    command(
                        sys.executable,
                        str(CHECKPOINT / "plot.py"),
                        "--query",
                        args.query,
                        "--run-dir",
                        str(directory),
                        "--label",
                        args.policy,
                        *target,
                        env=dict(os.environ, MPLBACKEND="Agg"),
                        timeout=120,
                    ).strip()
                )
                if spec["status"] == "measured":
                    spec["status"] = "complete"
            except (
                RuntimeError,
                OSError,
                ValueError,
                subprocess.TimeoutExpired,
            ) as exc:
                spec["plot_error"] = str(exc)
                if spec["status"] == "measured":
                    spec["status"] = "failed"
                    raise
                print(f"Plotting failed: {exc}", file=sys.stderr)
            finally:
                write_json(directory / "run.json", spec)
        else:
            write_json(directory / "run.json", spec)


if __name__ == "__main__":

    def interrupted(_signal, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupted)
    try:
        main()
    except (
        RuntimeError,
        OSError,
        ValueError,
        KeyError,
        ImportError,
        subprocess.TimeoutExpired,
        yaml.YAMLError,
    ) as exc:
        sys.exit(str(exc))
    except KeyboardInterrupt:
        sys.exit(130)
