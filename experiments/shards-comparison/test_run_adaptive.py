from argparse import Namespace
import unittest
import tempfile
from pathlib import Path
from run_adaptive import copy_committed_output, manifest, SOURCE_VERTEX_IDS, qualify_restorations


class AdaptiveManifestTest(unittest.TestCase):
    def test_output_copy_retries_without_mixing_partial_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            calls = []
            def command(args, timeout):
                path = Path(args[-1])
                path.mkdir()
                calls.append(path)
                (path / 'part').write_text('partial' if len(calls) == 1 else 'complete')
                if len(calls) == 1:
                    raise RuntimeError('stream interrupted')
            copy_committed_output(command, 'trial', root)
            self.assertEqual((root / 'committed-output-attempt-1' / 'part').read_text(), 'partial')
            self.assertEqual((root / 'committed-output' / 'part').read_text(), 'complete')

    def test_restore_is_mandatory_after_attempt_change_without_orphans(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            signal = {'restoration_required': True, 'observed_restored_checkpoint_ids': []}
            self.assertFalse(qualify_restorations(root, {}, signal)['source_restore_verified'])
            self.assertTrue(qualify_restorations(root, {}, {**signal, 'restoration_required': False})['source_restore_verified'])
            logs = root / 'live-logs'
            logs.mkdir()
            rows = [f'Q8_INPUT_OFFSET action={action} source={source} partition={part} parallelism=2 checkpoint=12 next=100'
                for action in ('snapshot', 'restore') for source in ('Persons', 'Auctions') for part in (0, 1)]
            (logs / 'taskmanager-one.log').write_text('\n'.join(rows))
            result = qualify_restorations(root, {}, signal)
            self.assertTrue(result['source_restore_verified'])
            self.assertEqual(result['restored_checkpoint_id'], 12)
            self.assertFalse(qualify_restorations(root, {}, {**signal, 'observed_restored_checkpoint_ids': [13]})['source_restore_verified'])

    def test_paired_arms_differ_only_in_estimator(self):
        args = Namespace(managed_memory='1024m', memory_base_mb=128, estimator='shards', mode='adaptive',
            host_root='/var/lib/a4s-runs', run_id='same-run', node='one', plan='180:1000:3500,300:1667:5833',
            parallelism=1, window_seconds=10, checkpoint_seconds=10, namespace='owned', image='runtime:pin',
            service_account='flink', jar_uri='local:///a4s-run-state/Query8.jar', helper_image='runtime:pin')
        shards, _ = manifest(args, 12345)
        args.estimator = 'quickmrc'
        quick, _ = manifest(args, 12345)
        config = shards['spec']['flinkConfiguration']
        self.assertEqual(set(config['job.autoscaler.vertex.exclude.ids'].split(';')), SOURCE_VERTEX_IDS)
        self.assertEqual(config['job.autoscaler.a4s.memory-base.mb'], '128')
        self.assertEqual(config['job.autoscaler.metrics.window'], '3m')
        self.assertEqual(config['job.autoscaler.stabilization.interval'], '2m')
        config['state.backend.rocksdb.a4s.mrc-estimator'] = 'quickmrc'
        self.assertEqual(shards, quick)
        args.mode = 'calibration'
        args.parallelism = 2
        calibrated, _ = manifest(args, 12345)
        self.assertEqual(calibrated['spec']['flinkConfiguration']['job.autoscaler.scaling.enabled'], 'false')
        self.assertEqual(calibrated['spec']['job']['args'][5], '2')
        args.checkpoint_seconds = 30
        longer_checkpoint, _ = manifest(args, 12345)
        self.assertEqual(longer_checkpoint['spec']['flinkConfiguration']['execution.checkpointing.interval'], '30s')


if __name__ == '__main__':
    unittest.main()
