import unittest

from ipam_reconciler.file_ipam import run_multiprocess_check


class FileIPAMMultiProcessTest(unittest.TestCase):
    def test_concurrent_processes_and_shared_retry_key(self):
        report = run_multiprocess_check(processes=4, per_process=4)
        self.assertTrue(report["ok"], msg=report["violations"])
        self.assertEqual(report["processes"], 4)
        self.assertEqual(report["shared_retry_calls"], 12)
        self.assertEqual(report["unique_allocations"], 16)
        self.assertEqual(report["expected_sets"], 17)
        self.assertEqual(report["actual_sets"], 17)
        self.assertIsNotNone(report["shared_set_id"])


if __name__ == "__main__":
    unittest.main()
