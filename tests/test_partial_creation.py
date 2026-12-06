"""Tests for partial CNI ADD / sandbox-creation failures and DEL retries."""
import unittest

from ipam_reconciler import (
    AllocState,
    AllocationLedger,
    ClusterSnapshot,
    EventType,
    IpConflict,
    NodeEvent,
    Reconciler,
    RouteEntry,
    Sandbox,
    SandboxState,
    SimulatedCniClient,
)
from ipam_reconciler.models import Allocation


def build_partial_creation_case(del_fails=False):
    stale = Allocation(
        alloc_id="alloc-leak",
        node="node-1",
        pod_uid="uid-old",
        pod_name="old-pod",
        sandbox_id="sbx-leak",
        ip="10.1.0.7",
        network="podnet",
        state=AllocState.SANDBOX_FAILED,
        generation=1,
    )
    reuser = Allocation(
        alloc_id="alloc-reuse",
        node="node-1",
        pod_uid="uid-new",
        pod_name="new-pod",
        sandbox_id="sbx-reuse",
        ip="10.1.0.7",
        network="podnet",
        state=AllocState.ALLOCATED,
        generation=2,
    )
    ledger = AllocationLedger([stale, reuser])
    snapshot = ClusterSnapshot(
        nodes=["node-1"],
        live_pod_uids={"uid-new"},
        sandboxes=[
            Sandbox(
                "sbx-reuse",
                "node-1",
                "uid-new",
                "new-pod",
                "10.1.0.7",
                SandboxState.READY,
                2,
            )
        ],
        routes=[
            RouteEntry("rt-reuse", "node-1", "10.1.0.7", "uid-new", 2)
        ],
        events=[
            NodeEvent(
                node="node-1",
                event_type=EventType.CNI_DEL_TIMEOUT,
                at="2026-12-07T03:00:00+08:00",
                from_generation=1,
                to_generation=1,
                note="sandbox 创建失败后 DEL 未执行",
            )
        ],
        node_generations={"node-1": 2},
    )
    failing = {"alloc-leak"} if del_fails else set()
    return snapshot, ledger, SimulatedCniClient(failing)


class PartialCreationTest(unittest.TestCase):
    def test_duplicate_address_detected_from_leaked_ipam_record(self):
        snapshot, ledger, cni = build_partial_creation_case()
        reconciler = Reconciler(snapshot, ledger, cni)

        conflicts = reconciler.find_conflicts()
        self.assertEqual(1, len(conflicts))
        conflict = conflicts[0]
        self.assertIsInstance(conflict, IpConflict)
        self.assertEqual("10.1.0.7", conflict.ip)
        self.assertEqual(
            ["alloc-leak", "alloc-reuse"], conflict.allocation_ids
        )
        self.assertEqual("alloc-reuse", conflict.live_holder_alloc_id)

    def test_leaked_ip_released_only_after_gates_pass(self):
        snapshot, ledger, cni = build_partial_creation_case()
        plan = Reconciler(snapshot, ledger, cni).build_plan(execute=True)

        self.assertEqual(["10.1.0.7"], plan.released_ips)
        self.assertEqual(
            AllocState.RELEASED, ledger.get("alloc-leak").state
        )
        self.assertEqual(
            AllocState.ALLOCATED, ledger.get("alloc-reuse").state
        )
        self.assertEqual([], plan.remaining_conflicts)
        self.assertIn("alloc-leak", cni.deleted)

    def test_failed_del_keeps_reference_and_retries(self):
        snapshot, ledger, cni = build_partial_creation_case(del_fails=True)
        first = Reconciler(snapshot, ledger, cni).build_plan(execute=True)

        self.assertEqual([], first.released_ips)
        leaked = ledger.get("alloc-leak")
        self.assertEqual(AllocState.DEL_FAILED, leaked.state)
        self.assertEqual(1, leaked.del_attempts)
        self.assertIn("simulated CNI DEL timeout", leaked.last_error)
        self.assertEqual(1, len(first.del_failures))
        self.assertEqual(1, len(first.remaining_conflicts))

        cni.recover("alloc-leak")
        second = Reconciler(snapshot, ledger, cni).build_plan(execute=True)

        self.assertEqual(["10.1.0.7"], second.released_ips)
        self.assertEqual(
            AllocState.RELEASED, ledger.get("alloc-leak").state
        )
        self.assertEqual(1, ledger.get("alloc-leak").del_attempts)
        self.assertEqual(
            ["alloc-leak", "alloc-leak"], cni.attempts
        )
        self.assertEqual([], second.remaining_conflicts)


if __name__ == "__main__":
    unittest.main()
