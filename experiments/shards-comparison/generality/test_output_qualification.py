import tempfile
import unittest
from pathlib import Path
from oracle import verify
from run_generality import orphan_terminal_evidence, source_restore_evidence


class QualificationTest(unittest.TestCase):
    def test_strict_and_optin_covered_orphan(self):
        row = '0\t0\t1'
        evidence = dict(job_state='FINISHED', all_vertices_finished=True,
                        no_active_writers=True, source_restore_verified=True)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'part-0-0').write_text(row+'\n')
            temporary = root / '.part-0-1.inprogress.abc'
            temporary.write_text(row+'\n')
            self.assertFalse(verify(root, [row])['passed'])
            report = verify(root, [row], evidence)
            self.assertTrue(report['passed'])
            self.assertTrue(report['terminal_orphans_qualified'])
            self.assertTrue(temporary.exists())
            temporary.write_text((row+'\n')*2)
            self.assertFalse(verify(root, [row], evidence)['passed'])
            temporary.write_text('99\t0\t2\n')
            self.assertFalse(verify(root, [row], evidence)['passed'])
            temporary.write_text(row+'\n')
            evidence['source_restore_verified'] = False
            self.assertFalse(verify(root, [row], evidence)['passed'])
            evidence['source_restore_verified'] = True
            evidence['no_active_writers'] = False
            self.assertFalse(verify(root, [row], evidence)['passed'])

    def test_incomplete_temporary_row_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'part-0').write_text('0\t0\t1\n')
            (root / '.part-0.inprogress.abc').write_text('0\t0')
            evidence = dict(job_state='FINISHED', all_vertices_finished=True,
                            no_active_writers=True, source_restore_verified=True)
            with self.assertRaises(ValueError):
                verify(root, ['0\t0\t1'], evidence)

    def test_exact_checkpoint_offsets_and_finished_writers(self):
        checkpoint = {'latest': {'restored': {'id': 7}}}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            log = root / 'taskmanager-stream-test.log'
            log.write_text('LOCALITY_OFFSET snapshot checkpoint=7 next=10\n'
                           'LOCALITY_OFFSET restore checkpoint=7 next=10\n')
            receipt = source_restore_evidence(root, checkpoint)
            self.assertTrue(receipt['source_restore_verified'])
            job = {'state': 'FINISHED', 'vertices': [dict(status='FINISHED', parallelism=1,
                                                         tasks={'FINISHED': 1})]}
            self.assertTrue(orphan_terminal_evidence(job, receipt)['no_active_writers'])
            job['vertices'][0]['tasks']['FINISHED'] = 0
            self.assertFalse(orphan_terminal_evidence(job, receipt)['no_active_writers'])
            log.write_text('LOCALITY_OFFSET snapshot checkpoint=7 next=10\n'
                           'LOCALITY_OFFSET restore checkpoint=7 next=11\n')
            self.assertFalse(source_restore_evidence(root, checkpoint)['source_restore_verified'])
