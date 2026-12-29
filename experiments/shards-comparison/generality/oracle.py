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


MASK = (1 << 64) - 1


def mix(z):
    """splitmix64 finalizer, identical to LocalityWorkload.mix on two's-complement longs."""
    z = (z + 0x9e3779b97f4a7c15) & MASK
    z = ((z ^ (z >> 30)) * 0xbf58476d1ce4e5b9) & MASK
    z = ((z ^ (z >> 27)) * 0x94d049bb133111eb) & MASK
    return z ^ (z >> 31)


def cache_plan(rate, hot_seconds, expanded_seconds, hot, expanded):
    """Offsets: [0, expanded) load, [expanded, phase) hot draws, [phase, total) full draws."""
    phase = expanded + rate * hot_seconds
    return phase, phase + rate * expanded_seconds


def cache_key(offset, phase, hot, expanded):
    if offset < expanded:
        return offset
    return mix(offset) % (hot if offset < phase else expanded)


def expected_cache(rate, hot_seconds, expanded_seconds, hot, expanded):
    phase, total = cache_plan(rate, hot_seconds, expanded_seconds, hot, expanded)
    counts = Counter()
    for offset in range(total):
        key = cache_key(offset, phase, hot, expanded)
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
    p.add_argument('--access', choices=['cyclic', 'cache'], default='cyclic')
    for flag in ['rate', 'hot-keys', 'expanded-keys']:
        p.add_argument('--' + flag, type=int, required=True)
    for flag in ['seconds', 'phase-seconds', 'hot-seconds', 'expanded-seconds']:
        p.add_argument('--' + flag, type=int)
    p.add_argument('--output', required=True)
    a = p.parse_args()
    if a.access == 'cache':
        if not (a.rate > 0 and a.hot_seconds and a.expanded_seconds and 0 < a.hot_keys <= a.expanded_keys):
            p.error('Invalid cache plan')
        rows = expected_cache(a.rate, a.hot_seconds, a.expanded_seconds, a.hot_keys, a.expanded_keys)
    else:
        if not (a.rate > 0 and a.seconds and a.phase_seconds and 0 < a.phase_seconds < a.seconds
                and 0 < a.hot_keys <= a.expanded_keys):
            p.error('Invalid plan')
        rows = expected(a.rate, a.seconds, a.phase_seconds, a.hot_keys, a.expanded_keys)
    result = verify(a.output, rows)
    print(json.dumps(result))
    raise SystemExit(0 if result['passed'] else 1)
