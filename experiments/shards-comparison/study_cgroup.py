#!/usr/bin/env python3
"""Collect per-container cgroup counters independently from Flink's REST collector."""
import argparse
import json
import subprocess
import time


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--kubeconfig", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    kubectl = ["kubectl", "--kubeconfig", args.kubeconfig, "--context", "default",
               "-n", args.namespace]
    with open(args.output, "a", buffering=1) as output:
        while True:
            row = {"timestamp_epoch": time.time()}
            try:
                result = subprocess.run(kubectl + ["get", "pods", "-l",
                    "app=" + args.run_id + ",component=taskmanager", "-o", "json"],
                    capture_output=True, text=True, timeout=15, check=True)
                pods = json.loads(result.stdout)["items"]
                row["pods"] = []
                for pod in pods:
                    name = pod["metadata"]["name"]
                    entry = {"name": name, "uid": pod["metadata"]["uid"],
                             "phase": pod["status"]["phase"]}
                    if entry["phase"] == "Running":
                        result = subprocess.run(kubectl + ["exec", name, "-c",
                            "flink-main-container", "--", "sh", "-c",
                            "cat /sys/fs/cgroup/cpu.stat; "
                            "printf '\\nmemory.current '; cat /sys/fs/cgroup/memory.current; "
                            "printf 'memory.peak '; cat /sys/fs/cgroup/memory.peak"],
                            capture_output=True, text=True, timeout=12)
                        entry.update({"exit_code": result.returncode, "raw": result.stdout,
                                      "stderr": result.stderr})
                    row["pods"].append(entry)
            except Exception as error:
                row["error"] = repr(error)
            output.write(json.dumps(row) + "\n")
            time.sleep(5)


if __name__ == "__main__":
    main()
