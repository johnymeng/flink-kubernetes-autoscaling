#!/usr/bin/env python3
"""Independent logical count oracle; compare emitted TSV multiset with committed parts."""
import argparse
from collections import Counter
from pathlib import Path


def expected(rate, seconds, phase_seconds, hot, expanded):
    counts = Counter()
    for offset in range(rate * seconds):
        key = offset % (hot if offset < rate * phase_seconds else expanded)
        counts[key] += 1
        yield f"{offset}\t{key}\t{counts[key]}"


def verify(root, rows, terminal_evidence=None, columns=3):
    import tempfile
    from output_verify import verify as verify_external
    with tempfile.TemporaryDirectory(prefix='generality-oracle-') as directory:
        expected_file = Path(directory) / 'expected.tsv'
        with expected_file.open('w') as handle:
            for row in rows:
                handle.write(row + '\n')
        report = verify_external(expected_file, Path(root), terminal_evidence, columns)
    report.update(expected=report['expected_rows'], actual=report['committed_rows'],
                  missing=report['missing_rows'], extra=report['extra_rows'])
    return report


if __name__ == '__main__':
    import json
    p = argparse.ArgumentParser()
    for flag in ['rate', 'seconds', 'phase-seconds', 'hot-keys', 'expanded-keys']:
        p.add_argument('--' + flag, type=int, required=True)
    p.add_argument('--output', required=True)
    a = p.parse_args()
    if not (a.rate > 0 and 0 < a.phase_seconds < a.seconds
            and 0 < a.hot_keys <= a.expanded_keys):
        p.error('Invalid plan')
    result = verify(a.output, expected(a.rate, a.seconds, a.phase_seconds,
                                     a.hot_keys, a.expanded_keys))
    print(json.dumps(result))
    raise SystemExit(0 if result['passed'] else 1)
