import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
import yaml
from run_generality import IDS, running, zero_sources, force_body

HERE = Path(__file__).resolve().parent


class RunnerTest(unittest.TestCase):
    def test_dry_run_fixed_and_adaptive(self):
        for workload, mode in [('locality', 'fixed'), ('locality', 'adaptive'), ('q5', 'adaptive')]:
            with self.subTest(workload=workload, mode=mode), tempfile.TemporaryDirectory() as tmp:
                output = Path(tmp) / 'run'
                subprocess.run([sys.executable, str(HERE / 'run_generality.py'),
                    '--workload', workload, '--mode', mode, '--kubeconfig', '/unused',
                    '--context', 'unused', '--namespace', 'test', '--run-id', 'test-generality',
                    '--image', 'unused:test', '--node', 'unused', '--output-dir', str(output),
                    '--dry-run'], check=True, capture_output=True)
                manifest = yaml.safe_load((output / 'deployment.yaml').read_text())
                config = manifest['spec']['flinkConfiguration']
                self.assertEqual(config['state.backend.rocksdb.metrics.block-cache-capacity'], 'true')
                self.assertFalse(json.loads((output / 'protocol.json').read_text())['allow_terminal_orphans'])
                self.assertEqual(config['job.autoscaler.scaling.enabled'], str(mode == 'adaptive').lower())
                if mode == 'adaptive':
                    excluded = set(config['job.autoscaler.vertex.exclude.ids'].split(';'))
                    self.assertEqual(excluded, {IDS[workload][0], IDS[workload][2]})
                    self.assertNotIn(IDS[workload][1], excluded)
                helper = yaml.safe_load((output / 'helper.yaml').read_text())
                self.assertEqual(helper['spec']['containers'][0]['securityContext']['runAsUser'], 0)
                self.assertIn('workload_jar', json.loads((output / 'artifact-sha256.json').read_text()))
                self.assertEqual(manifest['spec']['job']['jarURI'], 'local:///a4s-run-state/LocalityWorkload.jar')

    def test_roster_and_forced_profile_preservation(self):
        sample = {'vertices': {}}
        names = ['Source: Deterministic input', 'Keyed locality state', 'Sink: Committed output']
        for vid, name in zip(IDS['locality'], names):
            sample['vertices'][vid] = {'name': name, 'details': {'subtasks': [
                {'subtask': 0, 'status': 'RUNNING'}]}, 'subtasks': [
                {'metrics': [{'id': 'numRecordsOut', 'value': '0'}]}]}
        self.assertTrue(running(sample, 1))
        self.assertTrue(zero_sources(sample))
        self.assertFalse(running(sample, 2))
        requirements = {vid: {'parallelism': {'lowerBound': 1, 'upperBound': 1},
                             'appliedResourceProfile': {'managedMemory': 123456}}
                        for vid in sample['vertices']}
        body = force_body(requirements, IDS['locality'][1], {vid: 1 for vid in requirements})
        self.assertEqual(body[IDS['locality'][1]]['parallelism']['upperBound'], 2)
        self.assertEqual(body[IDS['locality'][0]]['resourceProfile']['managedMemory'], 123456)
        self.assertEqual(requirements[IDS['locality'][1]]['parallelism']['upperBound'], 1)
