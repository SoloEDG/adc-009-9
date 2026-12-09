"""CLI numeric contract regressions; takes the runner path as its argument."""
import json
import subprocess
import sys
import unittest
RUNNER = sys.argv.pop(1) if len(sys.argv) > 1 else 'native/runner'
class CliTests(unittest.TestCase):
    def test_malformed_numeric_fields_are_rejected(self):
        for field in range(4):
            for value in ('10junk', '1.5', '+1', '-0', ' 1', ''):
                args = ['10', '0', '3', '0']
                args[field] = value
                with self.subTest(field=field, value=value):
                    p = subprocess.run([RUNNER, 'atomic', *args], capture_output=True, text=True, timeout=5)
                    self.assertNotEqual(p.returncode, 0)
                    self.assertEqual(p.stdout, '')
    def test_valid_zero_tasks_and_non_power_of_two_capacity(self):
        for count in ('0', '100'):
            p = subprocess.run([RUNNER, 'atomic', count, '2', '3', '0'], capture_output=True, text=True, timeout=5)
            self.assertEqual(p.returncode, 0, p.stderr)
            report = json.loads(p.stdout)
            self.assertEqual(report['tasks'], int(count))
            self.assertTrue(report['exactOnce'])
if __name__ == '__main__':
    unittest.main()
