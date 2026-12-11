from pathlib import Path
import subprocess
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
TOOLS = HERE / 'tools/target/q8-oracle-tools.jar'
WORKLOAD = HERE / 'workload/target/Query8.jar'


@unittest.skipUnless(TOOLS.exists() and WORKLOAD.exists(), 'Build workload and tools JARs first')
class BoundedOracleTest(unittest.TestCase):
    def test_bounded_join_matches_full_relation_across_windows_and_partition_counts(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cases = [('10:1000:3500', 2, 2, 10), ('2:100:350,2:200:700', 1, 2, 1),
                     ('2:0:350', 2, 2, 1), ('2:100:0', 2, 2, 1), ('4:350:100', 3, 1, 1)]
            for plan, pp, ap, window in cases:
                with self.subTest(plan=plan, pp=pp, ap=ap):
                    left, right = root / 'old.tsv', root / 'bounded.tsv'
                    tail = [plan, str(pp), str(ap), str(window)]
                    subprocess.run(['java', '-Xmx128m', '-cp', str(WORKLOAD),
                        'be.uclouvain.gepiciad.sources.Q8Oracle', *tail, str(left)], check=True, timeout=30)
                    subprocess.run(['java', '-Xmx128m', '-cp', str(TOOLS) + ':' + str(WORKLOAD),
                        'be.uclouvain.gepiciad.sources.Q8BoundedOracle', *tail, str(right)], check=True, timeout=30)
                    self.assertEqual(left.read_bytes(), right.read_bytes())


if __name__ == '__main__':
    unittest.main()
