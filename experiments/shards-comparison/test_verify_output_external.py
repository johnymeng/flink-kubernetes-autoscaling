import tempfile
from pathlib import Path
import unittest
from verify_output_external import verify


class CommittedOutputTest(unittest.TestCase):
    def test_replay_duplicates_are_failure_and_inprogress_does_not_count(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            expected = root / 'expected.tsv'
            row = '0\t1\t2\tbmFtZQ==\t3\n'
            expected.write_text(row)
            output = root / 'output'
            output.mkdir()
            (output / '.part-0.inprogress').write_text(row)
            self.assertFalse(verify(expected, output)['passed'])
            (output / 'part-0').write_text(row)
            self.assertFalse(verify(expected, output)['passed'])
            (output / '.part-0.inprogress').unlink()
            self.assertTrue(verify(expected, output)['passed'])
            (output / 'part-1').write_text(row)
            self.assertEqual(verify(expected, output)['extra_rows'], 1)
            self.assertFalse(verify(expected, output)['passed'])

    def test_empty_workload_cannot_certify_stateful_correctness(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            expected = root / 'expected.tsv'
            expected.touch()
            self.assertFalse(verify(expected, root)['passed'])


if __name__ == '__main__':
    unittest.main()

class TerminalOrphanTest(unittest.TestCase):
    def test_orphans_require_finished_restore_and_full_committed_coverage(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            expected, output = root / 'expected.tsv', root / 'output'
            output.mkdir()
            row = '0\t1\t2\tbmFtZQ==\t3\n'
            expected.write_text(row)
            (output / 'part-0').write_text(row)
            orphan = output / '.part-0.inprogress.old-attempt'
            orphan.write_text(row)
            evidence = {'job_state': 'FINISHED', 'all_vertices_finished': True,
                'no_active_writers': True, 'source_restore_verified': True}
            self.assertFalse(verify(expected, output)['passed'])
            self.assertTrue(verify(expected, output, evidence)['passed'])
            self.assertFalse(verify(expected, output, {**evidence, 'job_state': 'RUNNING'})['passed'])
            self.assertFalse(verify(expected, output, {**evidence, 'source_restore_verified': False})['passed'])
            orphan.write_text(row + row)
            result = verify(expected, output, evidence)
            self.assertFalse(result['passed'])
            self.assertEqual(result['temporary_artifacts'][0]['rows_not_covered_by_committed_multiset'], 1)
