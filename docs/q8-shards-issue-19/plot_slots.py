#!/usr/bin/env python3
"""Reconstruct Q8 slot allocation intervals from JobManager log events (UTC)."""
import argparse, datetime as dt, json, re
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
p=argparse.ArgumentParser(); p.add_argument('profile',type=Path); p.add_argument('output',type=Path); a=p.parse_args()
runs=['quickmrc-1','quickmrc-6','shards-3','shards-4']
fig,ax=plt.subplots(figsize=(9,3.8),layout='constrained')
for y,name in enumerate(runs):
    folder=a.profile/name
    release=json.loads((folder/'run.json').read_text())['release_ms']/1000
    lines=(folder/(name+'-jm.log')).read_text().splitlines()
    def timestamp(fragment):
        matches=[line for line in lines if fragment in line]
        if len(matches)!=1: raise ValueError(f'{name}: expected one {fragment}, found {len(matches)}')
        return dt.datetime.strptime(matches[0][:23],'%Y-%m-%d %H:%M:%S,%f').replace(tzinfo=dt.timezone.utc).timestamp()-release
    start=timestamp('Starting allocation of slot'); end=timestamp('Releasing slot [')
    ax.barh(y,end-start,left=start,height=.52,color='#3975a8' if name.startswith('quick') else '#319075')
ax.axvspan(45,170,color='grey',alpha=.12,label='Measurement window')
ax.axvline(0,color='black',linewidth=.8,linestyle=':')
ax.set_yticks(range(4),['QuickMRC · run 1','QuickMRC · run 6','SHARDS 4 MiB · run 3','SHARDS 4 MiB · run 4'])
ax.invert_yaxis(); ax.set(xlabel='Seconds from input release',title='Q8: one slot allocated per run (3 available)')
ax.grid(axis='x',alpha=.25); ax.legend(loc='lower right')
fig.savefig(a.output,dpi=165)
