import tempfile
import unittest
from pathlib import Path
from oracle import expected, verify


class OracleTest(unittest.TestCase):
    def test_phase_preserves_per_key_counts(self):
        self.assertEqual(list(expected(2, 3, 1, 1, 3)),
                         ['0\t0\t1', '1\t0\t2', '2\t2\t1',
                          '3\t0\t3', '4\t1\t1', '5\t2\t2'])

    def test_restore_duplicates_and_missing_outputs_fail(self):
        rows = list(expected(2, 3, 1, 1, 3))
        with tempfile.TemporaryDirectory() as directory:
            part = Path(directory) / 'part-0-0'
            part.write_text('\n'.join(reversed(rows))+'\n')
            self.assertTrue(verify(directory, rows)['passed'])
            part.write_text('\n'.join(rows[:-1] + [rows[0]])+'\n')
            report = verify(directory, rows)
            self.assertEqual((report['missing'], report['extra']), (1, 1))
            (Path(directory) / '.part-0-1.inprogress.abc').write_text('')
            self.assertFalse(verify(directory, rows)['passed'])
