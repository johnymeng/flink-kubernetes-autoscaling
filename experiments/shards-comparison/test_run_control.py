import copy
import unittest
from run_control import force_body, running, zero_sources, terminal_result
import urllib.error


class ControlGateTest(unittest.TestCase):
    def test_terminal_job_does_not_require_justin_or_live_taskmanager(self):
        requests = []
        cached = {'latest': {'completed': {'id': 20}}}
        def fetch(path):
            requests.append(path)
            if path.endswith('/checkpoints'):
                raise urllib.error.HTTPError(path, 404, 'Archived', {}, None)
            raise AssertionError('Terminal job queried live endpoint')
        result = {'jid': 'job', 'job': {'state': 'FINISHED'}}
        self.assertTrue(terminal_result(fetch, result, cached))
        self.assertEqual(result['checkpoints'], cached)
        self.assertEqual(requests, ['/jobs/job/checkpoints'])
        active = {'jid': 'job', 'job': {'state': 'RUNNING'}}
        self.assertFalse(terminal_result(fetch, active, cached))
        self.assertEqual(len(requests), 1)

    def test_force_preserves_exact_profiles_and_source_parallelism(self):
        requirements = {vid: {'parallelism': {'lowerBound': 1, 'upperBound': 2},
            'appliedResourceProfile': {'managedMemory': {'bytes': 123456789}, 'cpuCores': '0.25'}}
            for vid in ('person', 'auction', 'join')}
        original = copy.deepcopy(requirements)
        body = force_body(requirements, 'join', {'person': 2, 'auction': 2, 'join': 1})
        self.assertEqual(body['join']['parallelism'], {'lowerBound': 2, 'upperBound': 2})
        for vid in requirements:
            self.assertEqual(body[vid]['resourceProfile'], requirements[vid]['appliedResourceProfile'])
        self.assertEqual(body['person']['parallelism'], {'lowerBound': 2, 'upperBound': 2})
        self.assertEqual(requirements, original)
        del requirements['auction']['appliedResourceProfile']
        with self.assertRaises(RuntimeError):
            force_body(requirements, 'join')

    def test_partial_roster_and_missing_metrics_do_not_release_input(self):
        sample = {'vertices': {}}
        for name, count in [('Custom Source: Persons', 2), ('Custom Source: Auctions', 2), ('TumblingEventTimeWindows', 1)]:
            sample['vertices'][name] = {'name': name, 'details': {'subtasks': [
                {'subtask': i, 'status': 'RUNNING'} for i in range(count)]},
                'subtasks': [{'metrics': [{'id': 'numRecordsOut', 'value': '0'}]} for _ in range(count)]}
        self.assertTrue(running(sample, 1))
        self.assertTrue(zero_sources(sample))
        sample['vertices']['Custom Source: Persons']['subtasks'][0]['metrics'] = []
        self.assertFalse(zero_sources(sample))
        sample['vertices']['TumblingEventTimeWindows']['details']['subtasks'] = []
        self.assertFalse(running(sample, 1))


if __name__ == '__main__':
    unittest.main()
