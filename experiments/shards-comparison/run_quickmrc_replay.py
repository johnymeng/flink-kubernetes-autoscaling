#!/usr/bin/env python3
"""Reproduce QuickMRC replay on the archived historical trace."""
import concurrent.futures
import hashlib
import json
import os
from pathlib import Path
import subprocess

ROOT = Path("outputs/azure-estimator-sensitivity-20261203").resolve()
OUT = ROOT / "quickmrc-mae-v2"
TRACE = Path("/home/jzhang/workspace/shards-issue19-followup/trace/block-trace-0")
LIB = Path("/home/jzhang/workspace/shards-issue19-followup/librocksdbjni-linux64.so")
BIN = ROOT / "quickmrc-replay"
SOURCE = Path("experiments/shards-comparison/quickmrc_replay.cc").resolve()
RATES = ("0.001", "0.005", "0.01", "0.03", "0.10")


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run(config):
    rate, bits = config
    stem = f"historical-rate-{rate}-bits-{bits}"
    args = [str(BIN), str(TRACE), str(OUT / (stem + ".csv")),
            rate, str(bits), "111848106", "5", "10"]
    env = dict(os.environ, LD_LIBRARY_PATH=str(ROOT))
    with (OUT / (stem + ".log")).open("w") as log:
        result = subprocess.run(args, stdout=log, stderr=subprocess.STDOUT,
                                env=env, timeout=600)
    if result.returncode:
        raise RuntimeError(f"{stem}: exit {result.returncode}")
    return stem


def main():
    OUT.mkdir(parents=True, exist_ok=False)
    (OUT / "provenance.json").write_text(json.dumps({
        "trace": str(TRACE), "trace_sha256": sha256(TRACE),
        "library": str(LIB), "library_sha256": sha256(LIB),
        "replay_sha256": sha256(BIN), "source_sha256": sha256(SOURCE),
        "physical_capacity_bytes": 111848106, "warmup_seconds": 5,
        "window_seconds": 10, "quick_bin_units_4096_bytes": 256,
        "rates": RATES, "shard_bits": [0, 6],
        "population": "trace user Get, MultiGet and iterator data blocks",
        "reference": "independently simulated per-capacity RocksDB LRU caches",
        "limitations": "trace is a size-capped historical prefix; simulator "
        "omits other block traffic, pins, write-buffer charges and production concurrency"
    }, indent=2))
    env = dict(os.environ, LD_LIBRARY_PATH=str(ROOT))
    with (OUT / "self-test.log").open("w") as log:
        subprocess.run([str(BIN), "--self-test"], stdout=log, stderr=subprocess.STDOUT,
                       env=env, check=True, timeout=30)
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        for name in pool.map(run, ((rate, bits) for bits in (0, 6) for rate in RATES)):
            print(name, flush=True)


if __name__ == "__main__":
    main()
