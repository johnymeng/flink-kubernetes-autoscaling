#!/usr/bin/env python3
"""Replay the historical QuickMRC study using the rebased native library."""
import concurrent.futures
import hashlib
import json
import os
from pathlib import Path
import subprocess

ROOT = Path("outputs/quickmrc-main-57f48ab1").resolve()
BIN = ROOT / "quickmrc-replay"
LIB = ROOT / "native-src/java/target/librocksdbjni-linux64.so"
TRACE = Path("/home/jzhang/workspace/shards-issue19-followup/trace/block-trace-0")
COMPAT = Path("outputs/azure-estimator-sensitivity-20261203").resolve()
OUT = ROOT / "replay"
RATES = ("0.001", "0.005", "0.01", "0.03", "0.10")


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def run(config):
    rate, bits = config
    name = f"historical-rate-{rate}-bits-{bits}"
    command = [str(BIN), str(TRACE), str(OUT / (name + ".csv")), rate,
               str(bits), "111848106", "5", "10"]
    with (OUT / (name + ".log")).open("w") as log:
        subprocess.run(command, check=True, stdout=log, stderr=subprocess.STDOUT,
                       env=dict(os.environ, LD_LIBRARY_PATH=str(COMPAT)), timeout=600)
    return name


def main():
    OUT.mkdir(exist_ok=False)
    (OUT / "provenance.json").write_text(json.dumps({
        "git_head": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "library_sha256": digest(LIB), "replay_sha256": digest(BIN),
        "trace_sha256": digest(TRACE), "trace": str(TRACE),
        "physical_capacity_bytes": 111848106, "warmup_seconds": 5,
        "window_seconds": 10, "quick_bin_units_4096_bytes": 256,
        "shard_bits": [0, 6], "sampling_rates": RATES,
        "population": "user Get/MultiGet/iterator data blocks in historical Q8 trace",
        "limitations": "size-capped historical prefix; independently simulated per-capacity "
        "LRU caches share RocksDB's cache engine and omit other traffic/pins/WBM"
    }, indent=2))
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        for name in pool.map(run, ((rate, bits) for bits in (0, 6) for rate in RATES)):
            print(name, flush=True)


if __name__ == "__main__":
    main()
