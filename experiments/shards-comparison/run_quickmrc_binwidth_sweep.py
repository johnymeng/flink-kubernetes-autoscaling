#!/usr/bin/env python3
"""Run matched QuickMRC sampling/bin sweeps on the historical Q8 trace."""
import concurrent.futures
import hashlib
import json
import os
from pathlib import Path
import subprocess

ROOT = Path("outputs/quickmrc-main-57f48ab1/bin-width-analysis").resolve()
BIN = ROOT / "quickmrc-binwidth-replay"
TRACE = Path("/home/jzhang/workspace/shards-issue19-followup/trace/block-trace-0")
LIB = Path("outputs/quickmrc-main-57f48ab1/native-src/java/target/librocksdbjni-linux64.so")
COMPAT = Path("outputs/azure-estimator-sensitivity-20261203").resolve()
SOURCE = Path("experiments/shards-comparison/quickmrc_binwidth_replay.cc")
RATES = ("0.001", "0.005", "0.01", "0.03", "0.10")
WIDTHS = (1, 2, 4, 8)


def sha(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def run(case):
    bits, width, rate = case
    # Native bins are in 4 KiB units per shard; the fixed exporter maps
    # each shard-bin upper bound to (1 << bits) times its local width.
    units = width * 256 // (1 << bits)
    assert units * (1 << bits) == width * 256
    name = f"bits-{bits}-wholebin-{width}-rate-{rate}"
    command = [str(BIN), str(TRACE), str(ROOT / (name + ".csv")), rate,
               str(bits), "111848106", "5", "10", str(units)]
    with (ROOT / (name + ".log")).open("w") as log:
        subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=True,
                       timeout=600, env=dict(os.environ, LD_LIBRARY_PATH=str(COMPAT)))
    return name


def main():
    marker = ROOT / "provenance.json"
    if marker.exists():
        raise RuntimeError("Refusing to overwrite an existing sweep")
    marker.write_text(json.dumps({
        "git_head": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "native_library_sha256": sha(LIB), "trace_sha256": sha(TRACE),
        "replay_sha256": sha(BIN), "replay_source_sha256": sha(SOURCE),
        "physical_cache_bytes": 111848106, "warmup_seconds": 5,
        "window_seconds": 10, "sampling_rates": RATES,
        "shard_bits": [0, 6], "whole_cache_bin_widths_mib": WIDTHS,
        "native_bin_units": {"one_shard": [256, 512, 1024, 2048],
                             "64_shards": [4, 8, 16, 32]},
        "population": "historical trace user Get/MultiGet/iterator data-block accesses",
        "reference": "independent per-capacity RocksDB LRU cache instances"
    }, indent=2))
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        for name in pool.map(run, ((bits, width, rate)
                for bits in (0, 6) for width in WIDTHS for rate in RATES)):
            print(name, flush=True)


if __name__ == "__main__":
    main()
