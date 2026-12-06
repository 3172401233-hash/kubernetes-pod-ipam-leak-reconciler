"""Domain model describing one observed node.

All objects are plain snapshots. The reconciler never mutates the cluster;
the only state that changes during a run is the in-memory allocation ledger.
"""
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Set


class AllocState(str, Enum):
    """Lifecycle of an IPAM allocation record."""

    ALLOCATED = "ALLOCATED"
    SANDBOX_FAILED = "SANDBOX_FAILED"
    DEL_PENDING = "DEL_PENDING"
    DEL_FAILED = "DEL_FAILED"
    RELEASED = "RELEASED"


class SandboxState(str, Enum):
    """Observed kubelet pod sandbox state."""

    READY = "READY"
    NOTREADY = "NOTREADY"
    REMOVED = "REMOVED"


class EventType(str, Enum):
    """Node-level events the reconciler understands."""

    NODE_REBOOT = "NODE_REBOOT"
    CNI_DEL_TIMEOUT = "CNI_DEL_TIMEOUT"


@dataclass
class RouteEntry:
    """A routing table entry installed by the CNI plugin."""

    name: str
    node: str
    owner_ip: str
    pod_uid: str
    generation: int


@dataclass
class Sandbox:
    """A pod sandbox observed on a node.

    ``pod_uid`` tracks the pod across restarts; every sandbox creation gets a
    new unique ``sandbox_id`` and bumps the node's ``generation``.
    """

    sandbox_id: str
    node: str
    pod_uid: str
    pod_name: str
    ip: Optional[str]
    state: SandboxState
    generation: int


@dataclass
class Allocation:
    """One IPAM allocation ledger entry (the output of CNI ADD / IPAM)."""

    alloc_id: str
    node: str
    pod_uid: str
    pod_name: str
    sandbox_id: Optional[str]
    ip: str
    network: str
    state: AllocState
    generation: int
    interface: str = "eth0"
    del_attempts: int = 0
    last_error: Optional[str] = None

    def is_active(self) -> bool:
        """Whether the IPAM address is still reserved by this entry."""
        return self.state != AllocState.RELEASED


@dataclass
class NodeEvent:
    """A node event relevant to stale allocations."""

    node: str
    event_type: EventType
    at: str
    from_generation: int
    to_generation: int
    note: str = ""


@dataclass
class ClusterSnapshot:
    """Everything the reconciler can observe on the cluster at one moment."""

    nodes: List[str]
    live_pod_uids: Set[str]
    sandboxes: List[Sandbox]
    routes: List[RouteEntry]
    events: List[NodeEvent]
    node_generations: Dict[str, int] = field(default_factory=dict)

    def sandboxes_for(self, node: str) -> List[Sandbox]:
        return [sb for sb in self.sandboxes if sb.node == node]

    def routes_for(self, node: str) -> List[RouteEntry]:
        return [rt for rt in self.routes if rt.node == node]

    def events_for(self, node: str) -> List[NodeEvent]:
        return [ev for ev in self.events if ev.node == node]

    def find_sandbox(self, sandbox_id: str) -> Optional[Sandbox]:
        for sandbox in self.sandboxes:
            if sandbox.sandbox_id == sandbox_id:
                return sandbox
        return None

    def current_generation(self, node: str) -> int:
        return self.node_generations.get(node, 0)
