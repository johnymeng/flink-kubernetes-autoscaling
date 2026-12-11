#!/usr/bin/env python3
"""Run two alternating adaptive pairs, retaining every failed trial."""
import argparse
import json
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-prefix', required=True)
    parser.add_argument('--output-root', type=Path, required=True)
    parser.add_argument('--dry-run', action='store_true')
    args, forwarded = parser.parse_known_args()
    prohibited = ('--mode', '--run-id', '--output-dir', '--estimator')
    if any(item.split('=', 1)[0] in prohibited for item in forwarded):
        parser.error('wrapper owns mode/run-id/output-dir/estimator')
    args.output_root.mkdir(parents=True, exist_ok=False)
    results = []
    for index, estimator in enumerate(('quickmrc', 'shards', 'shards', 'quickmrc'), 1):
        run_id = f'{args.run_prefix}-{index}-{estimator}'
        output = args.output_root / run_id
        command = [sys.executable, str(HERE / 'run_adaptive.py'), '--mode', 'adaptive',
            '--run-id', run_id, '--output-dir', str(output), '--estimator', estimator, *forwarded]
        if args.dry_run:
            command.append('--dry-run')
        status = subprocess.run(command).returncode
        result = json.loads((output / 'result.json').read_text()) if (output / 'result.json').exists() else {}
        results.append({'run_id': run_id, 'estimator': estimator, 'returncode': status, 'result': result})
        (args.output_root / 'suite-results.json').write_text(json.dumps(results, indent=2))
        if any(key.startswith('cleanup_error_') for key in result):
            raise SystemExit('Scoped cleanup failed; stop before another trial')
    raise SystemExit(0 if all(r['returncode'] == 0 for r in results) else 1)


if __name__ == '__main__':
    main()
