import json
from pathlib import Path
import tempfile
import unittest
from analyze_calibration import analyze, metric


def sample(timestamp, attempt=0):
    vertices = {}
    for name in ('Persons', 'Auctions'):
        vertices[name] = {'name': 'Custom Source: ' + name, 'subtasks': [
            {'subtask': i, 'attempt': 0, 'status': 'RUNNING', 'metrics': [
                {'id': 'Source.q8Offered', 'value': str(timestamp * 2250)},
                {'id': 'Source.q8NextOffset', 'value': str(timestamp * 2250)},
                {'id': 'Source.q8Backlog', 'value': '0'}]} for i in range(2)]}
    vertices['join'] = {'name': 'TumblingEventTimeWindows', 'details': {'parallelism': 1},
        'subtasks': [{'subtask': 0, 'attempt': attempt, 'status': 'RUNNING', 'metrics': [
            {'id': 'numRecordsIn', 'value': str(timestamp * 9000 if not attempt else (timestamp - 120) * 9000)}]}]}
    return {'timestamp_epoch': timestamp, 'vertices': vertices,
        'requirements': {name: {'appliedResourceProfile': {'bytes': 123}} for name in vertices},
        'checkpoints': {'latest': {'completed': {'id': int(timestamp), 'trigger_timestamp': timestamp * 1000}}}}


class CalibrationAnalysisTest(unittest.TestCase):
    def test_task_input_counter_takes_precedence_over_chained_operator_counters(self):
        self.assertEqual(metric({'metrics': [{'id': 'numRecordsIn', 'value': '100'},
            {'id': 'Window.numRecordsIn', 'value': '100'}, {'id': 'Sink.numRecordsIn', 'value': '50'}]}, 'numRecordsIn'), 100)

    def test_changed_attempt_cannot_be_summed_into_capacity(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'protocol.json').write_text(json.dumps({'release_epoch_ms': 0, 'plan': '180:1000:3500',
                'run_id': 'test', 'parallelism': 1}))
            (root / 'result.json').write_text(json.dumps({'passed': True, 'output': {'passed': True}}))
            protocol = {'plan_per_source': '180:1000:3500', 'warmup_seconds_per_stage': 60}
            def write(attempt):
                (root / 'samples.jsonl').write_text('\n'.join(json.dumps(sample(t, attempt if t == 180 else 0)) for t in (60, 120, 180)))
            write(0)
            result = analyze(root, protocol)['stages'][0]
            self.assertTrue(result['sustainable'])
            self.assertEqual(result['join_processed_rate'], 9000)
            write(1)
            result = analyze(root, protocol)['stages'][0]
            self.assertFalse(result['sustainable'])
            self.assertIsNone(result['join_processed_delta_same_attempts'])
            self.assertEqual(result['attempt_roster_changes'], 1)


if __name__ == '__main__':
    unittest.main()
