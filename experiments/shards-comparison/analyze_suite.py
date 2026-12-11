"""Summarize raw trial receipts without turning missing observations into zero."""
import argparse
from collections import Counter
import json
from pathlib import Path


def analyze(directory):
    result = json.loads((directory / 'result.json').read_text()) if (directory / 'result.json').exists() else {}
    samples = []
    for line in (directory / 'samples.jsonl').read_text().splitlines() if (directory / 'samples.jsonl').exists() else []:
        samples.append(json.loads(line))
    valid = [s for s in samples if s.get('vertices')]
    statuses = Counter()
    previous = {}
    intervals = []
    profiles = []
    for s in valid:
        now = s['timestamp_epoch']
        roster = []
        for vid, v in s['vertices'].items():
            if 'a4s' in v:
                statuses[v['a4s'].get('mrcStatus', 'MISSING_STATUS')] += 1
            if 'Windows' not in v['name']:
                continue
            for task in v.get('subtasks', []):
                key = (vid, task['subtask'], task.get('attempt'))
                values = {m['id']: m['value'] for m in task.get('metrics', [])} if isinstance(task.get('metrics'), list) else {}
                if 'numRecordsIn' in values:
                    count = int(values['numRecordsIn'])
                    if key in previous:
                        t, n = previous[key]
                        if now > t and count >= n:
                            intervals.append({'start': t, 'end': now, 'records': count-n, 'subtask': task['subtask'], 'attempt': task.get('attempt')})
                    previous[key] = (now, count)
                roster.append([task['subtask'], task.get('attempt'), task.get('status')])
        applied = {vid: {'parallelism': len(s['vertices'].get(vid, {}).get('subtasks', [])),
                        'managed_bytes': r.get('appliedResourceProfile', {}).get('managedMemory', {}).get('bytes')}
                   for vid, r in s.get('requirements', {}).items()}
        identity = {'applied': applied, 'join_roster': roster}
        if not profiles or profiles[-1]['identity'] != identity:
            profiles.append({'timestamp_epoch': now, 'identity': identity})
    return {'run': directory.name, 'result': result, 'samples': len(samples), 'valid_samples': len(valid),
            'mrc_status_counts': dict(statuses), 'observed_profile_roster_changes': profiles,
            'join_input_records_from_compatible_attempt_deltas': sum(i['records'] for i in intervals),
            'join_intervals': intervals,
            'limitations': 'Attempt deltas omit unsampled edges and replay is not deduplicated. Use source offsets for logical backlog and committed oracle for correctness; fixed-VM task profiles do not prove cloud savings.'}


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('suite', type=Path)
    a = p.parse_args()
    reports = [analyze(d) for d in sorted(a.suite.iterdir()) if d.is_dir() and (d/'protocol.json').exists()]
    target = a.suite/'analysis.json'
    target.write_text(json.dumps(reports, indent=2)+'\n')
    print(target)
