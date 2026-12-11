#!/usr/bin/env python3
"""Run one bounded fixed-Q8 arm with a separate cgroup sampler."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import time


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--rate", required=True)
    parser.add_argument("--bin", default="4mb")
    parser.add_argument("--estimator", choices=["shards", "quickmrc"], default="shards")
    parser.add_argument("--seconds", type=int, default=360)
    parser.add_argument("--trace-host-jar", default=None)
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    root = args.root.resolve()
    root.mkdir(parents=True, exist_ok=True)
    scratch = root / "scratch"
    scratch.mkdir(exist_ok=True)
    kubeconfig = "/home/jzhang/.kube/a4s-azure-smoke-20261202.yaml"
    env = dict(os.environ, A4S_STUDY_RATE=args.rate, A4S_STUDY_BIN=args.bin,
               TMPDIR=str(scratch), PYTHONUNBUFFERED="1")
    if args.trace_host_jar:
        env["A4S_STUDY_TRACE_HOST_JAR"] = args.trace_host_jar
    command = ["python3", "experiments/shards-comparison/run_sensitivity.py",
        "--kubeconfig", kubeconfig, "--context", "default", "--namespace", "a4s-smoke",
        "--run-id", args.run_id, "--image", "localhost/a4s-q8-isolated:20261203",
        "--helper-image", "localhost/a4s-q8-isolated:20261203", "--node", "a4s-k3s-smoke",
        "--mode", "calibration", "--parallelism", "1", "--plan",
        f"{args.seconds}:1000:3500", "--startup-seconds", "150",
        "--timeout-seconds", str(150 + 590), "--estimator", args.estimator,
        "--oracle-tools-jar", "experiments/shards-comparison/tools/target/q8-oracle-tools.jar",
        "--output-dir", str(root / args.run_id)]
    monitor_command = ["python3", "experiments/shards-comparison/study_cgroup.py",
        "--kubeconfig", kubeconfig, "--namespace", "a4s-smoke", "--run-id", args.run_id,
        "--output", str(root / (args.run_id + "-cgroup.jsonl"))]
    with (root / (args.run_id + "-console.log")).open("w") as log:
        log.write("started_epoch=" + str(time.time()) + "\n")
        log.write("command=" + repr(command) + "\n")
        log.flush()
        monitor = subprocess.Popen(monitor_command, stdout=log, stderr=subprocess.STDOUT, env=env)
        try:
            result = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, env=env,
                                    timeout=1000)
            log.write("\nexit_code=" + str(result.returncode) + "\n")
        finally:
            monitor.terminate()
            try:
                monitor.wait(timeout=20)
            except subprocess.TimeoutExpired:
                monitor.kill()
                monitor.wait()
        if result.returncode == 0:
            return 0
        run_dir = root / args.run_id
        receipt_path = run_dir / "result.json"
        if not receipt_path.exists():
            return result.returncode
        receipt = json.loads(receipt_path.read_text())
        if not receipt.get("finished_epoch") or "kubectl failed: cp " not in receipt.get("error", ""):
            return result.returncode
        # The original failure and its partial copy remain untouched.
        recovered = run_dir / "recovered-output"
        copy = subprocess.run(["scp", "-r", "-i",
            "/home/jzhang/.ssh/a4s-azure-smoke-20261202",
            "a4sadmin@20.221.221.245:/var/lib/a4s-runs/" + args.run_id + "/output",
            str(recovered)], stdout=log, stderr=subprocess.STDOUT, timeout=180)
        if copy.returncode:
            return copy.returncode
        expected = run_dir / "independent-expected.tsv"
        oracle = subprocess.run(["java", "-Xmx512m", "-cp",
            "experiments/shards-comparison/tools/target/q8-oracle-tools.jar:"
            "experiments/shards-comparison/workload/target/Query8.jar",
            "be.uclouvain.gepiciad.sources.Q8BoundedOracle",
            f"{args.seconds}:1000:3500", "2", "2", "10", str(expected)],
            stdout=log, stderr=subprocess.STDOUT, timeout=120)
        if oracle.returncode:
            return oracle.returncode
        verify_path = run_dir / "independent-verification.json"
        with verify_path.open("w") as verification:
            verified = subprocess.run(["python3", "experiments/shards-comparison/"
                "verify_output_external.py", str(expected), str(recovered)],
                stdout=verification, stderr=log, env=env, timeout=300)
        return verified.returncode


if __name__ == "__main__":
    raise SystemExit(main())
