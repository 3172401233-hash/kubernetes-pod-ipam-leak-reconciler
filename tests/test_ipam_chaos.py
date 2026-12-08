import json
import unittest

from ipam_reconciler.chaos import (
    ChaosConfig,
    ChaosHarness,
    run_concurrent_retry_check,
)


class IPAMChaosRegressionTest(unittest.TestCase):
    def test_overlapping_faults_converge_without_violations(self):
        config = ChaosConfig(
            seed=424242,
            duration_s=70.0,
            tick_s=0.2,
            report_interval_s=1.0,
            churn_interval_s=1.0,
            target_utilization=0.84,
            node_count=4,
            blocks_per_family=4,
            offline_node_index=1,
            offline_start_s=15.0,
            offline_duration_s=25.0,
            partition_start_s=35.0,
            partition_duration_s=15.0,
            response_loss_at_s=38.0,
            response_loss_jobs=4,
            del_failure_at_s=8.0,
            migration_times=(6.0, 30.0),
            convergence_deadline_s=15.0,
        )
        report = ChaosHarness(config).run()

        self.assertTrue(
            report["ok"],
            msg="chaos report failed: %s\n%s"
            % (report["criteria"], json.dumps(report["violations"], ensure_ascii=False)),
        )
        self.assertEqual(report["violations"], [])
        self.assertTrue(report["criteria"]["recovery_within_15s"])
        self.assertLessEqual(max(report["recovery_times_s"]), 15.0)
        self.assertGreaterEqual(report["utilization"]["min"], 0.80)
        self.assertEqual(report["utilization"]["low_samples"], 0)
        self.assertTrue(report["criteria"]["no_pending_jobs"])
        self.assertGreaterEqual(report["metrics"]["idempotent_hits"], 4)
        self.assertGreater(report["metrics"]["delete_failures"], 0)

    def test_concurrent_retry_check(self):
        report = run_concurrent_retry_check(seed=7, keys=8, threads_per_key=4)
        self.assertTrue(report["ok"], report)
        self.assertEqual(report["unique_allocation_sets"], 8)
        self.assertEqual(report["violations"], [])


if __name__ == "__main__":
    unittest.main()
