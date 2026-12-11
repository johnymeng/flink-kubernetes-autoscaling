#!/usr/bin/env python3
"""Plot per-estimator means of the last valid Q8 measurement-window curves."""
import argparse
import json
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

parser = argparse.ArgumentParser()
parser.add_argument('profile', type=Path, help='Follow-up profile directory containing trial folders')
parser.add_argument('output', type=Path)
args = parser.parse_args()
mib = 1024 * 1024
series = {}
for group, names in {'QuickMRC, 1 MiB bins': ['quickmrc-1', 'quickmrc-6'],
                     'SHARDS, 4 MiB bins': ['shards-3', 'shards-4']}.items():
    curves = []
    for name in names:
        with (args.profile / name / 'samples.jsonl').open() as f:
            rows = [json.loads(line) for line in f]
        row = next(r for r in reversed(rows) if 45 <= r['elapsed_s'] <= 170
                   and r.get('mrc', {}).get('mrcStatus') == 'AVAILABLE'
                   and r['mrc'].get('scaledMrc'))
        points = row['mrc']['scaledMrc']
        if isinstance(points, dict):
            points = points['points']
        curves.append({p['cacheSizeBytes']: p['missRate'] * 100 for p in points})
    common = sorted(set(curves[0]).intersection(*[set(c) for c in curves[1:]]))
    series[group] = (common, [sum(c[x] for c in curves) / len(curves) for x in common])
# Restrict both lines to capacities present in every run; no extrapolation.
common = sorted(set(series['QuickMRC, 1 MiB bins'][0]) & set(series['SHARDS, 4 MiB bins'][0]))
fig, ax = plt.subplots(figsize=(8, 5), layout='constrained')
for label, (xs, ys) in series.items():
    values = dict(zip(xs, ys))
    ax.plot([x / mib for x in common], [values[x] for x in common], label=label, linewidth=2.4)
ax.axvline(106.7, color='0.4', linestyle=':', label='Physical cache ≈106.7 MiB')
ax.set(xscale='log', xlabel='Cache size (MiB)', ylabel='Estimated miss rate (%)',
       title='Q8: mean of two runs per estimator')
ax.grid(alpha=.25)
ax.legend()
fig.text(.02, -.04, 'Last available poll at ~168 s. QuickMRC: poll interval; SHARDS: cache lifetime.\nShared 4 MiB grid only; shaded uncertainty is not implied.', fontsize=9)
fig.savefig(args.output, dpi=165, bbox_inches='tight')
