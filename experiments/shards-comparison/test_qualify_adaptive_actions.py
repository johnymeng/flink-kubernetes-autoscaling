import copy
import unittest
from qualify_adaptive_actions import ActionTracker


def sample(timestamp, memory=100, attempt=0, checkpoint=None, restored=None):
    vertices, requirements = {}, {}
    for name, count in [('Custom Source: Persons', 2), ('Custom Source: Auctions', 2), ('TumblingEventTimeWindows', 1)]:
        profile = {'managedMemory': {'bytes': memory if 'Windows' in name else 100}}
        vertices[name] = {'name': name, 'details': {'parallelism': count},
            'subtasks': [{'subtask': i, 'attempt': attempt, 'status': 'RUNNING'} for i in range(count)]}
        requirements[name] = {'parallelism': {'lowerBound': count, 'upperBound': count},
            'resourceProfile': profile, 'appliedResourceProfile': profile}
    return {'jid': 'same-job', 'timestamp_epoch': timestamp, 'vertices': vertices, 'requirements': requirements,
        'checkpoints': {'latest': {'completed': checkpoint, 'restored': {'id': restored} if restored else None}}}


class AdaptiveActionsTest(unittest.TestCase):
    def test_multiple_memory_only_p1_actions_each_need_new_checkpoint(self):
        tracker = ActionTracker()
        tracker.start(sample(0))
        tracker.observe(sample(10, memory=200, attempt=1, restored=5))
        self.assertFalse(tracker.report()['all_observed_actions_qualified'])
        tracker.observe(sample(20, memory=200, attempt=1, restored=5,
            checkpoint={'id': 6, 'trigger_timestamp': 11000}))
        self.assertTrue(tracker.report()['all_observed_actions_qualified'])
        tracker.observe(sample(30, memory=300, attempt=2, restored=6))
        self.assertEqual(tracker.report()['incomplete_actions'], [2])
        tracker.observe(sample(40, memory=300, attempt=2, restored=6,
            checkpoint={'id': 7, 'trigger_timestamp': 31000}))
        result = tracker.report()
        self.assertEqual(len(result['actions']), 2)
        self.assertTrue(result['all_observed_actions_qualified'])
        self.assertTrue(result['restoration_required'])
        self.assertEqual(result['observed_restored_checkpoint_ids'], [5, 6])

    def test_no_change_calibration_does_not_require_restore(self):
        tracker = ActionTracker()
        tracker.start(sample(0))
        tracker.observe(sample(10))
        self.assertFalse(tracker.report()['restoration_required'])
        self.assertEqual(tracker.report()['actions'], [])

    def test_finished_source_during_drain_is_not_an_action(self):
        tracker = ActionTracker()
        tracker.start(sample(0))
        draining = sample(10)
        for sub in draining['vertices']['Custom Source: Persons']['subtasks']:
            sub['status'] = 'FINISHED'
        draining['requirements']['Custom Source: Persons']['appliedResourceProfile'] = None
        tracker.observe(draining)
        self.assertEqual(tracker.report()['actions'], [])
        # An actual interruption after a source finishes must still be recorded.
        draining['timestamp_epoch'] = 20
        draining['vertices']['TumblingEventTimeWindows']['subtasks'][0]['status'] = 'CANCELED'
        tracker.observe(draining)
        self.assertEqual(tracker.report()['incomplete_actions'], [1])

    def test_finished_source_does_not_hide_other_profile_changes(self):
        tracker = ActionTracker()
        tracker.start(sample(0))
        draining = sample(10)
        for sub in draining['vertices']['Custom Source: Persons']['subtasks']:
            sub['status'] = 'FINISHED'
        draining['requirements']['Custom Source: Persons']['appliedResourceProfile'] = None
        draining['requirements']['TumblingEventTimeWindows']['appliedResourceProfile'] = {'managedMemory': {'bytes': 200}}
        tracker.observe(draining)
        self.assertEqual(tracker.report()['incomplete_actions'], [1])

    def test_attempt_or_restoration_requires_receipt_even_without_orphan(self):
        tracker = ActionTracker()
        tracker.start(sample(0))
        tracker.observe(sample(10, attempt=1))
        tracker.observe(sample(20, attempt=1, checkpoint={'id': 3, 'trigger_timestamp': 11000}))
        self.assertTrue(tracker.report()['restoration_required'])
        self.assertEqual(tracker.report()['observed_restored_checkpoint_ids'], [])
        restored = ActionTracker()
        restored.start(sample(0))
        restored.observe(sample(10, restored=8))
        self.assertTrue(restored.report()['restoration_required'])
        self.assertFalse(restored.report()['all_observed_actions_qualified'])

    def test_superseded_action_stays_an_unqualified_outcome(self):
        tracker = ActionTracker()
        tracker.start(sample(0))
        tracker.observe(sample(10, memory=200, attempt=1))
        tracker.observe(sample(20, memory=300, attempt=2))
        tracker.observe(sample(30, memory=300, attempt=2, checkpoint={'id': 4, 'trigger_timestamp': 21000}))
        self.assertEqual(tracker.report()['incomplete_actions'], [1])
        self.assertEqual(tracker.report()['actions'][0]['outcome'], 'superseded_before_post_change_checkpoint')


if __name__ == '__main__':
    unittest.main()
