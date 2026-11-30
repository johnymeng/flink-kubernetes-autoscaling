#!/usr/bin/env python3
"""Apply pinned linters to owned files changed since the merge base."""

import re
import subprocess
import sys
from pathlib import Path


def changed_files(base):
    output = subprocess.check_output(
        ["git", "diff", "--name-only", "-z", "--diff-filter=ACMRT", base, "HEAD"],
        text=True,
    )
    return [Path(path) for path in output.rstrip("\0").split("\0") if path]


def lint(command):
    print("+", *command, flush=True)
    return subprocess.run(command, check=False).returncode == 0


def main():
    base = sys.argv[1]
    paths = changed_files(base)
    result = True
    for path in paths:
        name = path.as_posix()
        if name.startswith(("scripts/", "experiments/")) and path.suffix == ".py":
            result &= lint(["ruff", "check", "--select", "E9,F,I", name])
            result &= lint(["ruff", "format", "--check", name])
        if name.startswith(("scripts/", "images/", "cluster/", "experiments/")):
            if path.suffix == ".sh":
                result &= lint(["bash", "-n", name])
                result &= lint(
                    ["shellcheck", "--severity=warning", "-e", "SC1091", name]
                )
            if path.suffix in {".yaml", ".yml"}:
                config = "{extends: default, rules: {line-length: disable, document-start: disable, truthy: disable}}"
                result &= lint(["yamllint", "--strict", "-d", config, name])
        if path.name == "Dockerfile" and (
            name.startswith("images/")
            or name == "sources/operators/flink-kubernetes-operator-a4s/Dockerfile"
        ):
            result &= lint(
                [
                    "hadolint",
                    "--failure-threshold",
                    "error",
                    "--ignore",
                    "DL3006",
                    name,
                ]
            )
        if name.startswith("sources/libs/frocksdb/") and path.suffix in {
            ".c",
            ".cc",
            ".cpp",
            ".h",
            ".hpp",
        }:
            diff = subprocess.check_output(
                ["git", "diff", "-U0", base, "HEAD", "--", name], text=True
            )
            ranges = []
            for start, count in re.findall(r"^@@ .* \+(\d+)(?:,(\d+))? @@", diff, re.M):
                length = int(count or 1)
                if length:
                    ranges.append(f"--lines={start}:{int(start) + length - 1}")
            if ranges:
                result &= lint(
                    ["clang-format-18", "--dry-run", "--Werror", *ranges, name]
                )
    return 0 if result else 1


if __name__ == "__main__":
    sys.exit(main())
