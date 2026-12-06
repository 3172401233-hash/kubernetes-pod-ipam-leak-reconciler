"""Hand-built demo scenario and the node-reboot state transition."""
from copy import deepcopy

from .cni import SimulatedCniClient
from .ledger import AllocationLedger
from .models import (
    AllocState,
    Allocation,
    ClusterSnapshot,
    EventType,
    NodeEvent,
    RouteEntry,
    Sandbox,
    SandboxState,
)


def build_demo():
    """Build the same broken node an operator would observe.

    Returns a tuple of snapshot, ledger and simulated CNI client.
    """
    allocations = [
        # 10.0.0.11: CNI ADD succeeded, sandbox creation then failed.
        # The IPAM record leaked; kubelet later handed the address to a new
        # pod (uid-b), producing a duplicate address.
        Allocation(
            alloc_id="alloc-a",
            node="node-1",
            pod_uid="uid-a",
            pod_name="pod-a",
            sandbox_id="sbx-a",
            ip="10.0.0.11",
            network="podnet",
            state=AllocState.SANDBOX_FAILED,
            generation=1,
        ),
        Allocation(
            alloc_id="alloc-b",
            node="node-1",
            pod_uid="uid-b",
            pod_name="pod-b",
            sandbox_id="sbx-b",
            ip="10.0.0.11",
            network="podnet",
            state=AllocState.ALLOCATED,
            generation=2,
        ),
        # 10.0.0.12: node rebooted. The old gen-1 sandbox object is still
        # lingering and the gen-1 route was not cleaned, so release is gated.
        Allocation(
            alloc_id="alloc-c-old",
            node="node-1",
            pod_uid="uid-c",
            pod_name="pod-c",
            sandbox_id="sbx-c-old",
            ip="10.0.0.12",
            network="podnet",
            state=AllocState.ALLOCATED,
            generation=1,
        ),
        Allocation(
            alloc_id="alloc-c-new",
            node="node-1",
            pod_uid="uid-c",
            pod_name="pod-c",
            sandbox_id="sbx-c-new",
            ip="10.0.0.12",
            network="podnet",
            state=AllocState.ALLOCATED,
            generation=2,
        ),
        # 10.0.0.13: sandbox is gone and routes are gone, but every CNI DEL
        # times out. The reference must stay until DEL eventually succeeds.
        Allocation(
            alloc_id="alloc-d",
            node="node-1",
            pod_uid="uid-d",
            pod_name="pod-d",
            sandbox_id="sbx-d",
            ip="10.0.0.13",
            network="podnet",
            state=AllocState.ALLOCATED,
            generation=1,
        ),
        # 10.0.0.14: healthy workload, must never be touched.
        Allocation(
            alloc_id="alloc-e",
            node="node-1",
            pod_uid="uid-e",
            pod_name="pod-e",
            sandbox_id="sbx-e",
            ip="10.0.0.14",
            network="podnet",
            state=AllocState.ALLOCATED,
            generation=2,
        ),
    ]

    sandboxes = [
        Sandbox("sbx-b", "node-1", "uid-b", "pod-b", "10.0.0.11",
                SandboxState.READY, 2),
        # Lingering pre-reboot sandbox for pod-c.
        Sandbox("sbx-c-old", "node-1", "uid-c", "pod-c", "10.0.0.12",
                SandboxState.NOTREADY, 1),
        Sandbox("sbx-c-new", "node-1", "uid-c", "pod-c", "10.0.0.12",
                SandboxState.READY, 2),
        Sandbox("sbx-e", "node-1", "uid-e", "pod-e", "10.0.0.14",
                SandboxState.READY, 2),
    ]

    routes = [
        RouteEntry("rt-b", "node-1", "10.0.0.11", "uid-b", 2),
        # Stale gen-1 route still pointing at the old pod-c path.
        RouteEntry("rt-c-old", "node-1", "10.0.0.12", "uid-c", 1),
        RouteEntry("rt-c-new", "node-1", "10.0.0.12", "uid-c", 2),
        RouteEntry("rt-e", "node-1", "10.0.0.14", "uid-e", 2),
    ]

    events = [
        NodeEvent(
            node="node-1",
            event_type=EventType.NODE_REBOOT,
            at="2026-12-07T01:00:00+08:00",
            from_generation=1,
            to_generation=2,
            note="节点重启，容器运行时重建全部 sandbox",
        ),
        NodeEvent(
            node="node-1",
            event_type=EventType.CNI_DEL_TIMEOUT,
            at="2026-12-07T01:05:00+08:00",
            from_generation=1,
            to_generation=1,
            note="alloc-d 的 CNI DEL 超时，引用未释放",
        ),
    ]

    snapshot = ClusterSnapshot(
        nodes=["node-1"],
        live_pod_uids={"uid-b", "uid-c", "uid-e"},
        sandboxes=sandboxes,
        routes=routes,
        events=events,
        node_generations={"node-1": 2},
    )
    ledger = AllocationLedger(allocations)
    cni = SimulatedCniClient(failing_alloc_ids={"alloc-d"})
    return snapshot, ledger, cni


def apply_node_reboot(snapshot: ClusterSnapshot, node: str, new_generation: int):
    """Model a node reboot in-place.

    A real reboot destroys every runtime sandbox and route. The test keeps a
    copy of the pre-reboot state so it can deliberately leave an orphan behind.
    """
    old_generation = snapshot.current_generation(node)
    snapshot.events.append(
        NodeEvent(
            node=node,
            event_type=EventType.NODE_REBOOT,
            at="2026-12-07T02:00:00+08:00",
            from_generation=old_generation,
            to_generation=new_generation,
            note="模拟节点重启",
        )
    )
    snapshot.sandboxes = [
        sandbox
        for sandbox in snapshot.sandboxes
        if sandbox.node != node
    ]
    snapshot.routes = [
        route for route in snapshot.routes if route.node != node
    ]
    snapshot.node_generations[node] = new_generation


def simulate_operator_cleanup(
    snapshot: ClusterSnapshot,
    sandbox_ids=None,
    route_names=None,
) -> None:
    """Model operator cleanup of lingering sandboxes and stale routes.

    With explicit ids only those objects are removed; otherwise every
    pre-current-generation sandbox/route on each known node is cleaned.
    """
    if sandbox_ids is not None or route_names is not None:
        sandbox_ids = set(sandbox_ids or [])
        route_names = set(route_names or [])
        snapshot.sandboxes = [
            sandbox
            for sandbox in snapshot.sandboxes
            if sandbox.sandbox_id not in sandbox_ids
        ]
        snapshot.routes = [
            route
            for route in snapshot.routes
            if route.name not in route_names
        ]
        return

    snapshot.sandboxes = [
        sandbox
        for sandbox in snapshot.sandboxes
        if sandbox.generation >= snapshot.current_generation(sandbox.node)
    ]
    snapshot.routes = [
        route
        for route in snapshot.routes
        if route.generation >= snapshot.current_generation(route.node)
    ]


def snapshot_copy(snapshot: ClusterSnapshot) -> ClusterSnapshot:
    return deepcopy(snapshot)
