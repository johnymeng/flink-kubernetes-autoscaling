import tempfile
from pathlib import Path
import unittest
from verify_output import verify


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
