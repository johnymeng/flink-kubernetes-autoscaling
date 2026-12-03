#!/usr/bin/env python3
"""Match all committed FileSink rows against the independent input oracle."""

import sys
from collections import Counter
from pathlib import Path

output = Path(sys.argv[1])
size = int(sys.argv[2])
expected = Counter(f"{index},{index % 8},{index // 8 + 1}" for index in range(size))
actual = Counter(
    row
    for path in output.rglob("part-*")
    if path.is_file()
    for row in path.read_text().splitlines()
)
if actual != expected:
    print(f"Pending or wrong output: {sum(actual.values())}/{size} committed rows")
    sys.exit(1)
print(f"All {size} committed rows match their source position and keyed state")
