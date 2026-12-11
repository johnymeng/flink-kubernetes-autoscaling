"""Fail-closed qualification of every observed post-startup actuation.

Observation times are collector times, not decision/ACK or exact restart times.
The tracker cannot certify actions wholly hidden between polls; logs remain
necessary for the final audit and source restore receipts.
"""
import json


def signature(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'))


def view(sample):
    vertices = sample.get('vertices', {})
    requirements = sample.get('requirements', {})
    targets = {vid: {'parallelism': req.get('parallelism'), 'resourceProfile': req.get('resourceProfile')}
        for vid, req in requirements.items()}
    profiles = {vid: req.get('appliedResourceProfile') for vid, req in requirements.items()}
    roster = {vid: sorted((sub.get('subtask'), sub.get('attempt')) for sub in vertex.get('subtasks', []))
        for vid, vertex in vertices.items()}
    complete = bool(vertices) and set(vertices) == set(requirements) and all(profiles.values())
    for vid, vertex in vertices.items():
        count = vertex.get('details', {}).get('parallelism')
        subs = vertex.get('subtasks', [])
        complete = complete and bool(count) and len(subs) == count and {s['subtask'] for s in subs} == set(range(count)) and all(s.get('status') == 'RUNNING' for s in subs)
        if 'Custom Source:' in vertex.get('name', '') and count != 2:
            complete = False
    config = sample.get('deployment', {}).get('spec', {}).get('flinkConfiguration', {})
    overrides = {key: config.get(key) for key in
        ('pipeline.jobvertex-parallelism-overrides', 'pipeline.jobvertex-resourceprofile-overrides')}
    restored = sample.get('checkpoints', {}).get('latest', {}).get('restored')
    return {'targets': targets, 'profiles': profiles, 'roster': roster, 'complete': bool(complete),
        'applied': {'profiles': profiles, 'roster': roster}, 'overrides': overrides,
        'restored': restored.get('id') if restored else None}


class ActionTracker:
    def __init__(self):
        self.baseline = None
        self.previous = None
        self.actions = []
        self.pending = None
        self.restoration_required = False
        self.restored_checkpoint_ids = set()
        self.job_id_changes = []
        self.initial_jid = None

    def start(self, sample):
        self.baseline = self.previous = view(sample)
        self.initial_jid = sample.get('jid')
        self._restore_signals(sample, self.previous)

    def _restore_signals(self, sample, current):
        if current['restored'] is not None:
            self.restoration_required = True
            self.restored_checkpoint_ids.add(current['restored'])
        for vertex in sample.get('vertices', {}).values():
            if any((sub.get('attempt') or 0) > 0 for sub in vertex.get('subtasks', [])):
                self.restoration_required = True
        if sample.get('jid') != self.initial_jid:
            self.restoration_required = True
            if sample.get('jid') not in self.job_id_changes:
                self.job_id_changes.append(sample.get('jid'))

    def observe(self, sample):
        if self.baseline is None:
            return
        now = sample['timestamp_epoch']
        current = view(sample)
        self._restore_signals(sample, current)
        if not current['targets']:
            checkpoint = sample.get('checkpoints', {}).get('latest', {}).get('completed')
            if self.pending and self.pending.get('complete_running_roster_epoch') is not None and checkpoint and checkpoint.get('trigger_timestamp', 0) > self.pending['complete_running_roster_epoch'] * 1000:
                self.pending['post_change_checkpoint'] = checkpoint
                self.pending['outcome'] = 'qualified_roster_and_checkpoint'
                self.pending = None
            return  # Terminal samples may expose only archived checkpoint data.
        previous = self.previous
        # A bounded source may finish while other vertices are still draining.
        # Keep the last running baseline so a later interruption is not hidden.
        if (self.pending is None and current['targets'] == previous['targets']
                and current['overrides'] == previous['overrides']
                and current['roster'] == previous['roster']
                and current['restored'] == previous['restored']
                and previous['complete'] and not current['complete']):
            statuses = [sub.get('status') for vertex in sample.get('vertices', {}).values()
                        for sub in vertex.get('subtasks', [])]
            finished = {vid for vid, vertex in sample.get('vertices', {}).items()
                        if all(sub.get('status') == 'FINISHED' for sub in vertex.get('subtasks', []))}
            profiles_match = all(current['profiles'].get(vid) == profile
                or (vid in finished and current['profiles'].get(vid) is None)
                for vid, profile in previous['profiles'].items())
            if statuses and 'FINISHED' in statuses and set(statuses) <= {'RUNNING', 'FINISHED'} and profiles_match:
                return
        target_changed = current['targets'] != previous['targets']
        override_changed = current['overrides'] != previous['overrides']
        applied_changed = current['complete'] and current['applied'] != self.baseline['applied']
        interrupted = not current['complete'] and previous['complete']
        restored_changed = current['restored'] is not None and current['restored'] != previous['restored']
        new_change = target_changed or override_changed or applied_changed or interrupted or restored_changed
        # A second native target after an already observed native target is a
        # new action. Preserve the unfinished predecessor as an outcome.
        if self.pending and target_changed and self.pending.get('native_target_seen'):
            self.pending['outcome'] = 'superseded_before_post_change_checkpoint'
            self.pending = None
        if self.pending is None and new_change:
            self.pending = {'action': len(self.actions) + 1, 'first_observed_epoch': now,
                'outcome': 'incomplete', 'reasons': [], 'native_target_seen': False,
                'required_profiles': {}, 'required_parallelisms': {},
                'baseline_applied': self.baseline['applied']}
            self.actions.append(self.pending)
        action = self.pending
        if action:
            for reason, changed in [('requirements', target_changed), ('deployment_overrides', override_changed),
                    ('applied_profile_or_attempt', applied_changed), ('incomplete_running_roster', interrupted), ('restored_checkpoint', restored_changed)]:
                if changed and reason not in action['reasons']:
                    action['reasons'].append(reason)
            if target_changed:
                action['native_target_seen'] = True
                action['last_native_target_epoch'] = now
                for vid, target in current['targets'].items():
                    old = previous['targets'].get(vid, {})
                    if target.get('resourceProfile') != old.get('resourceProfile'):
                        action['required_profiles'][vid] = target['resourceProfile']
                    if target.get('parallelism') != old.get('parallelism'):
                        action['required_parallelisms'][vid] = target['parallelism']
            matches = current['complete'] and current['applied'] != action['baseline_applied']
            for vid, expected in action['required_profiles'].items():
                matches = matches and current['profiles'].get(vid) == expected
            for vid, bounds in action['required_parallelisms'].items():
                p = sample['vertices'].get(vid, {}).get('details', {}).get('parallelism', 0)
                matches = matches and bounds['lowerBound'] <= p <= bounds['upperBound']
            if matches:
                roster_signature = signature(current['applied'])
                if action.get('running_signature') != roster_signature:
                    action['running_signature'] = roster_signature
                    action['complete_running_roster_epoch'] = now
                checkpoint = sample.get('checkpoints', {}).get('latest', {}).get('completed')
                if checkpoint and checkpoint.get('trigger_timestamp', 0) > action['complete_running_roster_epoch'] * 1000:
                    action['post_change_checkpoint'] = checkpoint
                    action['outcome'] = 'qualified_roster_and_checkpoint'
                    self.pending = None
                    self.baseline = current
            else:
                action.pop('complete_running_roster_epoch', None)
                action.pop('running_signature', None)
        self.previous = current

    def report(self):
        incomplete = [a['action'] for a in self.actions if a['outcome'] != 'qualified_roster_and_checkpoint']
        return {'actions': self.actions, 'incomplete_actions': incomplete,
            'all_observed_actions_qualified': not incomplete,
            'restoration_required': self.restoration_required,
            'observed_restored_checkpoint_ids': sorted(self.restored_checkpoint_ids),
            'unsupported_job_id_changes': self.job_id_changes}
