"""Tests for node reboot, stale generation and the two release gates."""
import unittest

from ipam_reconciler import (
    AllocState,
    Allocation,
    AllocationLedger,
    ClusterSnapshot,
    EventType,
    Reconciler,
    RouteEntry,
    Sandbox,
    SandboxState,
    SimulatedCniClient,
)
from ipam_reconciler.scenario import (
    apply_node_reboot,
    simulate_operator_cleanup,
)


def build_reboot_case():
    old_record = Allocation(
        alloc_id="alloc-old",
        node="node-1",
        pod_uid="uid-p",
        pod_name="pod-p",
        sandbox_id="sbx-old",
        ip="10.2.0.9",
        network="podnet",
        state=AllocState.ALLOCATED,
        generation=1,
    )
    new_record = Allocation(
        alloc_id="alloc-new",
        node="node-1",
        pod_uid="uid-p",
        pod_name="pod-p",
        sandbox_id="sbx-new",
        ip="10.2.0.9",
        network="podnet",
        state=AllocState.ALLOCATED,
        generation=2,
    )
    ledger = AllocationLedger([old_record, new_record])
    snapshot = ClusterSnapshot(
        nodes=["node-1"],
        live_pod_uids={"uid-p"},
        sandboxes=[
            Sandbox(
                "sbx-old",
                "node-1",
                "uid-p",
                "pod-p",
                "10.2.0.9",
                SandboxState.READY,
                1,
            )
        ],
        routes=[
            RouteEntry("rt-old", "node-1", "10.2.0.9", "uid-p", 1)
        ],
        events=[],
        node_generations={"node-1": 1},
    )
    return snapshot, ledger, SimulatedCniClient()


class NodeRebootTest(unittest.TestCase):
    def test_reboot_clears_runtime_and_old_record_conflicts_with_new_pod(self):
        snapshot, ledger, cni = build_reboot_case()

        apply_node_reboot(snapshot, "node-1", new_generation=2)
        self.assertEqual(2, snapshot.current_generation("node-1"))
        self.assertEqual([], snapshot.sandboxes)
        self.assertEqual([], snapshot.routes)
        self.assertEqual(
            EventType.NODE_REBOOT, snapshot.events[-1].event_type
        )

        snapshot.sandboxes.append(
            Sandbox(
                "sbx-new",
                "node-1",
                "uid-p",
                "pod-p",
                "10.2.0.9",
                SandboxState.READY,
                2,
            )
        )
        snapshot.routes.append(
            RouteEntry("rt-new", "node-1", "10.2.0.9", "uid-p", 2)
        )

        reconciler = Reconciler(snapshot, ledger, cni)
        conflicts = reconciler.find_conflicts()
        self.assertEqual(1, len(conflicts))
        self.assertEqual("10.2.0.9", conflicts[0].ip)

        plan = reconciler.build_plan(execute=True)
        self.assertEqual(["10.2.0.9"], plan.released_ips)
        self.assertEqual(
            AllocState.RELEASED, ledger.get("alloc-old").state
        )
        self.assertEqual(
            AllocState.ALLOCATED, ledger.get("alloc-new").state
        )
        self.assertEqual([], plan.remaining_conflicts)

    def test_lingering_sandbox_and_route_block_release_until_both_gone(self):
        snapshot, ledger, cni = build_reboot_case()

        apply_node_reboot(snapshot, "node-1", new_generation=2)
        # Runtime cleanup was incomplete: old sandbox object and old route
        # remain, while the new-generation sandbox is already running.
        snapshot.sandboxes.extend(
            [
                Sandbox(
                    "sbx-old",
                    "node-1",
                    "uid-p",
                    "pod-p",
                    "10.2.0.9",
                    SandboxState.NOTREADY,
                    1,
                ),
                Sandbox(
                    "sbx-new",
                    "node-1",
                    "uid-p",
                    "pod-p",
                    "10.2.0.9",
                    SandboxState.READY,
                    2,
                ),
            ]
        )
        snapshot.routes.extend(
            [
                RouteEntry("rt-old", "node-1", "10.2.0.9", "uid-p", 1),
                RouteEntry("rt-new", "node-1", "10.2.0.9", "uid-p", 2),
            ]
        )

        reconciler = Reconciler(snapshot, ledger, cni)
        orphans = reconciler.find_orphans()
        self.assertEqual(["sbx-old"], [item.sandbox_id for item in orphans])

        blocked_plan = reconciler.build_plan(execute=True)
        self.assertEqual([], blocked_plan.released_ips)
        self.assertEqual(
            AllocState.ALLOCATED, ledger.get("alloc-old").state
        )
        self.assertNotIn("alloc-old", cni.deleted)
        gate_blocked = [
            step for step in blocked_plan.blocked_steps if "尚未确认消失" in step.detail
        ]
        self.assertEqual(1, len(gate_blocked))
        self.assertEqual(1, len(blocked_plan.remaining_conflicts))

        simulate_operator_cleanup(snapshot)
        recovered = Reconciler(snapshot, ledger, cni).build_plan(execute=True)
        self.assertEqual(["10.2.0.9"], recovered.released_ips)
        self.assertEqual(
            AllocState.RELEASED, ledger.get("alloc-old").state
        )
        self.assertEqual([], recovered.remaining_conflicts)

    def test_dry_run_plan_does_not_invoke_cni_or_mutate_ledger(self):
        snapshot, ledger, cni = build_reboot_case()
        apply_node_reboot(snapshot, "node-1", new_generation=2)

        plan = Reconciler(snapshot, ledger, cni).build_plan(execute=False)
        self.assertEqual([], cni.deleted)
        self.assertEqual([], cni.attempts)
        self.assertEqual([], plan.released_ips)
        self.assertEqual(
            AllocState.ALLOCATED, ledger.get("alloc-old").state
        )


if __name__ == "__main__":
    unittest.main()
