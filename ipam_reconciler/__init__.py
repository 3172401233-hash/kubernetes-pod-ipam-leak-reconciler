"""Offline IPAM leak reconciler for CNI-managed pod IPs.

The package works purely on observed state (allocation records, sandboxes,
live pod UIDs, routes and node events). It never connects to a real CNI
plugin, kubelet or Kubernetes API.
"""
from .cni import CniClient, CniDeleteError, SimulatedCniClient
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
from .planner import (
    IpConflict,
    OrphanSandbox,
    ReclaimPlan,
    Reconciler,
    RecoveryStep,
)

__all__ = [
    "AllocState",
    "Allocation",
    "AllocationLedger",
    "CniClient",
    "CniDeleteError",
    "ClusterSnapshot",
    "EventType",
    "IpConflict",
    "NodeEvent",
    "OrphanSandbox",
    "ReclaimPlan",
    "Reconciler",
    "RecoveryStep",
    "RouteEntry",
    "Sandbox",
    "SandboxState",
    "SimulatedCniClient",
]
