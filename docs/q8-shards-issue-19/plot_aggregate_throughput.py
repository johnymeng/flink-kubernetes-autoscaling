#!/usr/bin/env python3
"""Plot means of two Q8 trials per estimator on a common elapsed-time grid."""
import argparse
import importlib.util
import json
from pathlib import Path
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

p = argparse.ArgumentParser()
p.add_argument('profile', type=Path)
p.add_argument('output', type=Path)
a = p.parse_args()
spec = importlib.util.spec_from_file_location('followup', Path(__file__).with_name('plot_followup.py'))
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
fig, axes = plt.subplots(3, 1, figsize=(9, 8), sharex=True, layout='constrained')
groups = [('QuickMRC, 1 MiB bins', ['quickmrc-1', 'quickmrc-6']),
          ('SHARDS, 4 MiB bins', ['shards-3', 'shards-4'])]
keys = ['join_input_per_s', 'cpu_ms_per_1000_join_input', 'memory_mib']
for label, runs in groups:
    series = []
    for run in runs:
        with (a.profile / run / 'samples.jsonl').open() as f:
            series.append(module.estimate_intervals([json.loads(line) for line in f]))
    for ax, key in zip(axes, keys):
        # Restrict to the common measured period; do not extrapolate or bridge missing samples.
        grid = np.arange(0, 181, 5)
        interpolated = []
        for rows in series:
            pts = [(r['elapsed_s'], r[key]) for r in rows if r['job_state'] == 'RUNNING' and np.isfinite(r[key])]
            x, y = np.array(pts).T
            vals = np.interp(grid, x, y, left=np.nan, right=np.nan)
            idx = np.searchsorted(x, grid)
            for i, j in enumerate(idx):
                if j == 0 or j == len(x) or x[j] - x[j-1] > 12:
                    vals[i] = np.nan
            interpolated.append(vals)
        values = np.mean(interpolated, axis=0)
        ax.plot(grid, values, label=label, linewidth=2)
        ax.grid(alpha=.25)
for ax in axes:
    ax.axvspan(45, 170, color='grey', alpha=.10)
    ax.set_ylim(bottom=0)
    ax.set_xlim(left=0, right=180)
axes[0].set(title='Q8: mean of two runs per estimator', ylabel='Join inputs/s')
axes[0].legend()
axes[1].set_ylabel('TM CPU ms / 1,000 inputs')
axes[2].set(ylabel='TM memory (MiB)', xlabel='Seconds from input release')
fig.savefig(a.output, dpi=165)
