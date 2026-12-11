#!/usr/bin/env python3
"""Bounded-memory exact output multiset verification using external GNU sort."""
import argparse
import hashlib
import itertools
import json
import os
from pathlib import Path
import subprocess
import tempfile


def digest(path):
    value = hashlib.sha256()
    with path.open('rb') as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b''):
            value.update(chunk)
    return value.hexdigest()


def sort_rows(paths, target, scratch, columns):
    # Feed one stream, avoiding argument limits for many checkpoint part files.
    with target.open('wb') as output:
        process = subprocess.Popen(['sort', '-S', '128M', '-T', str(scratch)],
            stdin=subprocess.PIPE, stdout=output, env={**os.environ, 'LC_ALL': 'C'})
        try:
            for path in paths:
                with path.open('rb') as source:
                    for row in source:
                        if row.count(b'\t') != columns - 1 or not row.endswith(b'\n'):
                            raise ValueError('Malformed output row in ' + str(path))
                        process.stdin.write(row)
            process.stdin.close()
            if process.wait() != 0:
                raise RuntimeError('External sort failed')
        except BaseException:
            process.kill()
            process.wait()
            try:
                process.stdin.close()
            except BrokenPipeError:
                pass
            raise


def counts(path):
    with path.open('rb') as handle:
        for row, group in itertools.groupby(handle):
            yield row, sum(1 for _ in group)


def verify(expected, actual, terminal_evidence=None, columns=3):
    parts = sorted(path for path in actual.rglob('part-*') if path.is_file()
        and not any(component.startswith('.') for component in path.relative_to(actual).parts))
    pending = sorted(path for path in actual.rglob('*') if path.is_file()
        and any(token in path.name for token in ('inprogress', '.pending')))
    report = {'passed': False, 'expected_rows': 0, 'committed_rows': 0,
        'committed_parts': len(parts), 'pending_files': [str(p.relative_to(actual)) for p in pending],
        'missing_rows': 0, 'extra_rows': 0, 'missing_examples': [], 'extra_examples': [],
        'oracle_sha256': digest(expected),
        'part_sha256': {str(p.relative_to(actual)): digest(p) for p in parts}}
    with tempfile.TemporaryDirectory(prefix='generality-output-sort-') as directory:
        scratch = Path(directory)
        left, right = scratch / 'expected.sorted', scratch / 'actual.sorted'
        sort_rows([expected], left, scratch, columns)
        sort_rows(parts, right, scratch, columns)
        wanted, got = iter(counts(left)), iter(counts(right))
        a, b = next(wanted, None), next(got, None)
        while a is not None or b is not None:
            if b is None or (a is not None and a[0] < b[0]):
                row, need, have = a[0], a[1], 0
                a = next(wanted, None)
            elif a is None or b[0] < a[0]:
                row, need, have = b[0], 0, b[1]
                b = next(got, None)
            else:
                row, need, have = a[0], a[1], b[1]
                a, b = next(wanted, None), next(got, None)
            report['expected_rows'] += need
            report['committed_rows'] += have
            missing, extra = max(0, need - have), max(0, have - need)
            for label, count in [('missing', missing), ('extra', extra)]:
                report[label + '_rows'] += count
                if count and len(report[label + '_examples']) < 10:
                    report[label + '_examples'].append([row.decode('utf-8').rstrip('\n'), count])
        orphan_reports = []
        qualified_terminal = bool(terminal_evidence) and all(terminal_evidence.get(key) is True for key in
            ('all_vertices_finished', 'no_active_writers', 'source_restore_verified')) and terminal_evidence.get('job_state') == 'FINISHED'
        if pending and qualified_terminal:
            for index, path in enumerate(pending):
                sorted_orphan = scratch / ('orphan-' + str(index) + '.sorted')
                sort_rows([path], sorted_orphan, scratch, columns)
                committed = iter(counts(right))
                current = next(committed, None)
                row_count, uncovered = 0, 0
                for row, count in counts(sorted_orphan):
                    row_count += count
                    while current is not None and current[0] < row:
                        current = next(committed, None)
                    covered = current[1] if current is not None and current[0] == row else 0
                    uncovered += max(0, count - covered)
                orphan_reports.append({'path': str(path.relative_to(actual)), 'bytes': path.stat().st_size,
                    'sha256': digest(path), 'rows': row_count, 'rows_not_covered_by_committed_multiset': uncovered})
        report['terminal_evidence'] = terminal_evidence
        report['temporary_artifacts'] = orphan_reports
        report['terminal_orphans_qualified'] = bool(pending) and qualified_terminal and len(orphan_reports) == len(pending) and all(item['rows_not_covered_by_committed_multiset'] == 0 for item in orphan_reports)
    report['passed'] = bool(report['expected_rows']) and bool(parts) and (not pending or report['terminal_orphans_qualified']) and not report['missing_rows'] and not report['extra_rows']
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('expected', type=Path)
    parser.add_argument('committed_output', type=Path)
    parser.add_argument('--columns', type=int, choices=[3, 4], default=3)
    parser.add_argument('--allow-terminal-orphans', action='store_true')
    parser.add_argument('--terminal-evidence', type=Path)
    args = parser.parse_args()
    evidence = None
    if args.allow_terminal_orphans:
        if not args.terminal_evidence:
            parser.error('--allow-terminal-orphans requires --terminal-evidence JSON')
        evidence = json.loads(args.terminal_evidence.read_text())
    result = verify(args.expected, args.committed_output, evidence, args.columns)
    print(json.dumps(result, indent=2))
    raise SystemExit(0 if result['passed'] else 1)
