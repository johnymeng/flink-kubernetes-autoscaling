#!/usr/bin/env python3
"""Plot mean slot allocations from per-run JobManager allocation/release events."""
import argparse, datetime as dt, json
from pathlib import Path
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
p=argparse.ArgumentParser(); p.add_argument('profile',type=Path); p.add_argument('output',type=Path); a=p.parse_args()
groups=[('QuickMRC, 1 MiB bins',['quickmrc-1','quickmrc-6']),('SHARDS, 4 MiB bins',['shards-3','shards-4'])]
fig,ax=plt.subplots(figsize=(10,3.5),layout='constrained')
for label,names in groups:
    intervals=[]
    for name in names:
        folder=a.profile/name
        release=json.loads((folder/'run.json').read_text())['release_ms']/1000
        lines=(folder/(name+'-jm.log')).read_text().splitlines()
        def t(marker):
            found=[line for line in lines if marker in line]
            if len(found)!=1: raise ValueError(f'{name}: {marker}: {len(found)} events')
            return dt.datetime.strptime(found[0][:23],'%Y-%m-%d %H:%M:%S,%f').replace(tzinfo=dt.timezone.utc).timestamp()-release
        intervals.append((t('Starting allocation of slot'),t('Releasing slot [')))
    # Measurement window shared by all runs; both allocations span it entirely.
    x=np.arange(45,171,5); values=[sum(start <= s < end for start,end in intervals)/len(intervals) for s in x]
    ax.plot(x,values,marker='.',markersize=4,label=label,alpha=.85)
ax.set(xlabel='Elapsed time from input release (s)',ylabel='Task slots allocated',title='Q8 task slots during the measurement window',ylim=(0,3.2),yticks=[0,1,2,3])
ax.grid(alpha=.25); ax.legend(); fig.savefig(a.output,dpi=165)
