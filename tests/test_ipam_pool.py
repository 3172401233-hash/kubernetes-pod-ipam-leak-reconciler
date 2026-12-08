import unittest
from concurrent.futures import ThreadPoolExecutor

from ipam_reconciler.ipam_core import (
    AdmissionLimit,
    AddressBlock,
    CacheEntry,
    IPAMControlPlane,
    IPAMLimits,
    NodeObservation,
    NodeReport,
    RequestGate,
    StateCapacity,
    UnsafeReleaseError,
    VirtualClock,
)
from ipam_reconciler.chaos import ChaosDeleteHandler


class IPAMPoolSafetyTest(unittest.TestCase):
    def test_concurrent_same_business_key_returns_one_allocation(self):
        control_plane = IPAMControlPlane()

        def allocate(_: int):
            return control_plane.allocate(
                "same-pod",
                node_id="node-a",
                request_id="retry-request",
            )

        with ThreadPoolExecutor(max_workers=32) as executor:
            results = list(executor.map(allocate, range(32)))

        self.assertEqual(len({result.alloc_set_id for result in results}), 1)
        self.assertEqual(control_plane.assert_invariants(), [])
        self.assertGreaterEqual(control_plane.metrics.duplicate_attempts_blocked, 31)

    def test_lost_response_retry_is_idempotent(self):
        control_plane = IPAMControlPlane()
        first = control_plane.allocate("pod-lost", node_id="node-a", request_id="req-1")
        retry = control_plane.allocate(
            "pod-lost",
            node_id="node-a",
            request_id="req-2",
        )

        self.assertTrue(retry.idempotent)
        self.assertEqual(first.alloc_set_id, retry.alloc_set_id)
        self.assertEqual(first.addresses, retry.addresses)
        self.assertEqual(control_plane.assert_invariants(), [])

    def test_expired_lease_is_not_reused_before_fresh_usage_report(self):
        clock = VirtualClock()
        limits = IPAMLimits(lease_ttl_s=10.0, observation_fresh_s=3.0)
        blocks = [
            AddressBlock("v4-block", "ipv4", "calico", "10.0.0.0/28"),
            AddressBlock("v6-block", "ipv6", "calico", "fd00::/124"),
        ]
        control_plane = IPAMControlPlane(blocks=blocks, limits=limits, clock=clock)
        control_plane.register_node("node-a", "calico", now=0.0)

        first = control_plane.allocate("pod-old", node_id="node-a", now=0.0)
        clock.advance(11.0)
        tick_result = control_plane.tick(clock.now())
        self.assertEqual(tick_result.expired, 2)
        old_lease = control_plane._leases[first.lease_ids["ipv4"]]
        self.assertEqual(old_lease.state, "EXPIRED")

        second = control_plane.allocate("pod-new", node_id="node-b", now=clock.now())
        self.assertNotEqual(second.addresses["ipv4"], first.addresses["ipv4"])
        self.assertNotEqual(second.addresses["ipv6"], first.addresses["ipv6"])

        report = NodeReport(
            node_id="node-a",
            entries=[first.to_cache_entry()],
            observations=[
                NodeObservation(
                    key=first.key,
                    pod_uid="pod-old",
                    network="podnet",
                    cni="calico",
                    active=True,
                    observed_at=clock.now(),
                )
            ],
            reported_at=clock.now(),
        )
        result = control_plane.handle_report(report)
        self.assertEqual(result.stale_entries_rejected, 0)
        renewed_lease = control_plane._leases[first.lease_ids["ipv4"]]
        self.assertEqual(renewed_lease.state, "ACTIVE")
        self.assertGreater(renewed_lease.expires_at, clock.now())
        self.assertEqual(control_plane.assert_invariants(), [])

    def test_stale_node_cache_never_overwrites_control_plane(self):
        clock = VirtualClock()
        control_plane = IPAMControlPlane(clock=clock)
        control_plane.register_node("node-a", "calico", now=0.0)
        allocation = control_plane.allocate("pod-cache", node_id="node-a", now=0.0)
        control_plane.renew_key(allocation.key, now=10.0)
        authoritative_version = control_plane._allocations[allocation.alloc_set_id].version

        stale_entry = CacheEntry(
            key=allocation.key,
            alloc_set_id=allocation.alloc_set_id,
            pod_uid="pod-cache",
            network="podnet",
            cni="calico",
            addresses=dict(allocation.addresses),
            version=1,
            resource_version=1,
        )
        stale_report = NodeReport(
            node_id="node-a",
            entries=[stale_entry],
            reported_at=10.0,
        )
        result = control_plane.handle_report(stale_report)
        self.assertEqual(result.stale_entries_rejected, 1)

        conflicting_entry = CacheEntry(
            key=allocation.key,
            alloc_set_id=allocation.alloc_set_id,
            pod_uid="pod-cache",
            network="podnet",
            cni="calico",
            addresses={"ipv4": "192.0.2.10", "ipv6": "2001:db8::10"},
            version=99,
            resource_version=99,
        )
        conflict_report = NodeReport(
            node_id="node-a",
            entries=[conflicting_entry],
            reported_at=11.0,
        )
        conflict_result = control_plane.handle_report(conflict_report)
        self.assertEqual(conflict_result.address_conflicts, 1)

        current = control_plane._allocations[allocation.alloc_set_id]
        self.assertEqual(current.version, authoritative_version)
        self.assertEqual(
            {
                family: control_plane._leases[lease_id].address
                for family, lease_id in current.lease_ids.items()
            },
            allocation.addresses,
        )
        self.assertEqual(control_plane.assert_invariants(), [])

    def test_long_offline_node_recovers_within_15_seconds(self):
        clock = VirtualClock(start=0.0)
        limits = IPAMLimits(lease_ttl_s=10.0, convergence_deadline_s=15.0)
        control_plane = IPAMControlPlane(limits=limits, clock=clock)
        control_plane.register_node("offline-node", "calico", now=0.0)
        first = control_plane.allocate("pod-a", node_id="offline-node", now=0.0)
        second = control_plane.allocate("pod-b", node_id="offline-node", now=0.0)
        control_plane.disconnect_node("offline-node", 0.0)

        for step in range(1, 101):
            clock.advance(0.2)
            control_plane.tick(clock.now())

        self.assertAlmostEqual(clock.now(), 20.0, places=6)
        self.assertNotEqual(
            first.addresses["ipv4"],
            control_plane.allocate("pod-c", node_id="other-node", now=clock.now()).addresses["ipv4"],
        )

        recovery_started = clock.now()
        report = NodeReport(
            node_id="offline-node",
            entries=[first.to_cache_entry(), second.to_cache_entry()],
            observations=[
                NodeObservation(
                    key=item.key,
                    pod_uid=item.pod_uid,
                    network=item.network,
                    cni=item.cni,
                    active=True,
                    observed_at=clock.now(),
                )
                for item in (first, second)
            ],
            reported_at=clock.now(),
        )
        control_plane.handle_report(report)
        converged, reasons = control_plane.is_node_converged("offline-node", clock.now())
        recovery_seconds = clock.now() - recovery_started
        self.assertTrue(converged, reasons)
        self.assertLessEqual(recovery_seconds, limits.convergence_deadline_s)
        self.assertEqual(control_plane.assert_invariants(), [])

    def test_release_gate_and_cni_failure_retry_do_not_leak(self):
        delete_handler = ChaosDeleteHandler()
        control_plane = IPAMControlPlane(delete_handler=delete_handler)
        control_plane.register_node("node-a", "calico")
        allocation = control_plane.allocate("pod-release", node_id="node-a", now=0.0)

        ready_report = NodeReport(
            node_id="node-a",
            observations=[
                NodeObservation(
                    key=allocation.key,
                    pod_uid="pod-release",
                    network="podnet",
                    cni="calico",
                    active=True,
                    sandbox_state="READY",
                    route_present=True,
                    observed_at=0.0,
                )
            ],
            reported_at=0.0,
        )
        control_plane.handle_report(ready_report)
        with self.assertRaises(UnsafeReleaseError):
            control_plane.request_release(allocation.key, now=1.0)

        gone_report = NodeReport(
            node_id="node-a",
            observations=[
                NodeObservation(
                    key=allocation.key,
                    pod_uid="pod-release",
                    network="podnet",
                    cni="calico",
                    active=False,
                    sandbox_state="REMOVED",
                    route_present=False,
                    observed_at=1.0,
                )
            ],
            reported_at=1.0,
        )
        control_plane.handle_report(gone_report)
        delete_handler.fail_key(allocation.key, attempts=2)
        control_plane.request_release(allocation.key, now=1.0)

        states = [
            control_plane._leases[lease_id].state
            for lease_id in allocation.lease_ids.values()
        ]
        self.assertIn("DEL_FAILED", states)

        control_plane.tick(1.2)
        for lease_id in allocation.lease_ids.values():
            self.assertEqual(control_plane._leases[lease_id].state, "RELEASED")
        self.assertEqual(
            control_plane._allocations[allocation.alloc_set_id].state,
            "RELEASED",
        )
        self.assertEqual(control_plane.assert_invariants(), [])

    def test_block_migration_keeps_records_and_unique_addresses(self):
        blocks = [
            AddressBlock("calico-v4", "ipv4", "calico", "10.0.0.0/28"),
            AddressBlock("calico-v6", "ipv6", "calico", "fd00::/124"),
            AddressBlock("cilium-v4", "ipv4", "cilium", "10.1.0.0/28"),
            AddressBlock("cilium-v6", "ipv6", "cilium", "fd00:1::/124"),
        ]
        control_plane = IPAMControlPlane(blocks=blocks)
        for index in range(5):
            control_plane.allocate("migrate-pod-%d" % index, cni="calico", node_id="n1")

        before = control_plane.block_stats("calico-v4")
        migration = control_plane.migrate_block("calico-v4", "cilium", now=0.0)
        control_plane.complete_migration(migration.migration_id, now=1.0)
        after = control_plane.block_stats("calico-v4")

        self.assertEqual(before.used, 5)
        self.assertEqual(after.used, 5)
        self.assertEqual(after.owner_cni, "cilium")
        self.assertEqual(control_plane.assert_invariants(), [])

    def test_hard_request_and_state_caps_are_enforced(self):
        gate = RequestGate(max_inflight=1)
        with gate.slot(timeout=0.1):
            with self.assertRaises(AdmissionLimit):
                with gate.slot(timeout=0.05):
                    pass

        tiny_blocks = [AddressBlock("tiny-v4", "ipv4", "calico", "10.0.0.0/28")]
        tiny_cp = IPAMControlPlane(
            blocks=tiny_blocks,
            limits=IPAMLimits(max_state_bytes=1),
        )
        with self.assertRaises(StateCapacity):
            tiny_cp.allocate("cap-pod", families=("ipv4",))

        capped_reports = IPAMControlPlane(limits=IPAMLimits(max_report_records=2))
        capped_reports.register_node("n")
        oversized = NodeReport(
            node_id="n",
            entries=[
                CacheEntry(
                    key="k-%d" % index,
                    alloc_set_id="a-%d" % index,
                    pod_uid="p-%d" % index,
                    network="podnet",
                    cni="calico",
                    addresses={},
                )
                for index in range(3)
            ],
        )
        with self.assertRaises(AdmissionLimit):
            capped_reports.handle_report(oversized)


if __name__ == "__main__":
    unittest.main()
