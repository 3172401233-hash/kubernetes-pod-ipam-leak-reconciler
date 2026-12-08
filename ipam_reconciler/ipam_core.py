"""Authoritative dual-stack IPAM state machine.

The module is intentionally standard-library only.  ``IPAMControlPlane`` is
the single in-process authority used by the chaos harness.  The separate
file-backed store in :mod:`ipam_reconciler.file_ipam` exercises real operating
system processes and ``fcntl`` locks.

The safety rules encoded here are:

* a business key (pod, network, CNI) has at most one non-released allocation
  set; retries return that set instead of creating another address;
* every ``(family, address)`` has at most one non-released lease;
* lease expiry only moves a lease to ``EXPIRED``; it never makes the address
  allocatable by itself;
* node reports are observations, never authoritative cache writes; stale cache
  versions are rejected and the control-plane record wins;
* block occupancy is always computed from lease records, never from a cached
  aggregate bitmap;
* request concurrency, retained records and estimated state bytes have hard
  limits.
"""

from __future__ import annotations

import ipaddress
import json
import threading
import time
from collections import OrderedDict
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple


class IPAMError(Exception):
    """Base class for IPAM control-plane errors."""


class PoolExhausted(IPAMError):
    """No usable address exists in the requested CNI/family blocks."""


class AdmissionLimit(IPAMError):
    """A request exceeded a hard concurrency or payload limit."""


class StateCapacity(IPAMError):
    """The retained state would exceed its configured byte/record cap."""


class UnsafeReleaseError(IPAMError):
    """A release was requested without evidence that the holder is gone."""


class LeaseFenced(IPAMError):
    """A renewal/report referenced a lease that is no longer authoritative."""


class StaleVersionError(IPAMError):
    """A node cache carried an older resource version than the control plane."""


class Family(str, Enum):
    IPV4 = "ipv4"
    IPV6 = "ipv6"


class LeaseState(str, Enum):
    ACTIVE = "ACTIVE"
    RESERVED = "RESERVED"
    EXPIRED = "EXPIRED"
    RELEASE_PENDING = "RELEASE_PENDING"
    DEL_FAILED = "DEL_FAILED"
    RELEASED = "RELEASED"


class AllocationState(str, Enum):
    ACTIVE = "ACTIVE"
    DELETING = "DELETING"
    RELEASED = "RELEASED"


class RequestState(str, Enum):
    PENDING = "PENDING"
    COMMITTED = "COMMITTED"
    FAILED = "FAILED"
    EXPIRED = "EXPIRED"


class Clock:
    """Monotonic clock abstraction used by deterministic scenarios."""

    def now(self) -> float:
        return time.monotonic()


class VirtualClock(Clock):
    def __init__(self, start: float = 1_000_000.0):
        self._now = start

    def now(self) -> float:
        return self._now

    def advance(self, seconds: float) -> float:
        self._now += float(seconds)
        return self._now


def business_key(pod_uid: str, network: str, cni: str) -> str:
    return "%s|%s|%s" % (pod_uid, network, cni)


def percentile(samples: Sequence[float], percent: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    index = max(0, int(round(percent * len(ordered))) - 1)
    return ordered[min(index, len(ordered) - 1)]


def object_size(value: Any) -> int:
    """Approximate retained memory in bytes, including Python object overhead."""
    try:
        payload = json.dumps(asdict(value), sort_keys=True, default=str)
    except TypeError:
        payload = json.dumps(value, sort_keys=True, default=str)
    return len(payload.encode("utf-8")) + 128


@dataclass(frozen=True)
class IPAMLimits:
    max_inflight: int = 256
    request_gate_timeout_s: float = 2.0
    max_request_records: int = 20_000
    max_alloc_sets: int = 20_000
    max_state_bytes: int = 64 * 1024 * 1024
    max_report_records: int = 4_096
    max_reconcile_batch: int = 4096
    lease_ttl_s: float = 10.0
    observation_fresh_s: float = 3.0
    dead_node_reclaim_delay_s: float = 10.0
    released_retention_s: float = 30.0
    convergence_deadline_s: float = 15.0


@dataclass
class AddressBlock:
    block_id: str
    family: str
    cni: str
    cidr: str
    owner_cni: Optional[str] = None
    state: str = "ACTIVE"
    generation: int = 1
    migration_id: Optional[str] = None
    addresses: List[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        if self.owner_cni is None:
            self.owner_cni = self.cni
        if not self.addresses:
            network = ipaddress.ip_network(self.cidr, strict=False)
            gateway = network.network_address + 1
            self.addresses = [
                str(address)
                for address in network.hosts()
                if address != gateway
            ]

    @property
    def capacity(self) -> int:
        return len(self.addresses)


def default_blocks() -> List[AddressBlock]:
    blocks: List[AddressBlock] = []
    for cni_index, cni in enumerate(("calico", "cilium")):
        for family in (Family.IPV4.value, Family.IPV6.value):
            for block_index in range(3):
                if family == Family.IPV4.value:
                    cidr = "10.%d.%d.0/27" % (2 + cni_index, block_index + 1)
                else:
                    cidr = "fd00:%x:%x::/123" % (
                        2 + cni_index,
                        block_index + 1,
                    )
                blocks.append(
                    AddressBlock(
                        block_id="blk-%s-%s-%d" % (cni, family, block_index),
                        family=family,
                        cni=cni,
                        cidr=cidr,
                    )
                )
    return blocks


@dataclass
class AddressLease:
    lease_id: str
    alloc_set_id: str
    family: str
    address: str
    block_id: str
    cni: str
    pod_uid: str
    network: str
    key: str
    node_id: Optional[str]
    state: str = LeaseState.ACTIVE.value
    version: int = 1
    fencing_epoch: int = 1
    created_at: float = 0.0
    expires_at: float = 0.0
    last_renewed_at: float = 0.0
    renewal_count: int = 0
    sandbox_id: Optional[str] = None
    reserved_until: Optional[float] = None
    last_error: Optional[str] = None


@dataclass
class PodAllocation:
    alloc_set_id: str
    key: str
    pod_uid: str
    network: str
    cni: str
    node_id: Optional[str]
    families: List[str]
    lease_ids: Dict[str, str] = field(default_factory=dict)
    created_at: float = 0.0
    updated_at: float = 0.0
    released_at: Optional[float] = None
    version: int = 1
    state: str = AllocationState.ACTIVE.value
    request_id: Optional[str] = None


@dataclass
class AllocationResult:
    alloc_set_id: str
    key: str
    pod_uid: str
    network: str
    cni: str
    node_id: Optional[str]
    addresses: Dict[str, str]
    lease_ids: Dict[str, str]
    version: int
    expires_at: float
    created_at: float
    idempotent: bool = False
    request_id: Optional[str] = None

    def to_cache_entry(self) -> "CacheEntry":
        return CacheEntry(
            key=self.key,
            alloc_set_id=self.alloc_set_id,
            pod_uid=self.pod_uid,
            network=self.network,
            cni=self.cni,
            addresses=dict(self.addresses),
            version=self.version,
            resource_version=self.version,
            state=AllocationState.ACTIVE.value,
        )


@dataclass
class CacheEntry:
    key: str
    alloc_set_id: str
    pod_uid: str
    network: str
    cni: str
    addresses: Dict[str, str]
    version: int = 1
    resource_version: int = 1
    state: str = AllocationState.ACTIVE.value


@dataclass
class NodeObservation:
    key: str
    pod_uid: str
    network: str
    cni: str
    active: bool = True
    sandbox_id: Optional[str] = None
    sandbox_state: str = "READY"
    route_present: bool = True
    generation: int = 1
    observed_at: float = 0.0

    def runtime_gone(self) -> bool:
        return (
            not self.active
            and self.sandbox_state in ("REMOVED", "GONE")
            and not self.route_present
        )


@dataclass
class NodeReport:
    node_id: str
    entries: List[CacheEntry] = field(default_factory=list)
    observations: List[NodeObservation] = field(default_factory=list)
    cache_version: int = 0
    reported_at: Optional[float] = None


@dataclass
class NodeState:
    node_id: str
    cni: str = "unknown"
    online: bool = True
    registered_at: float = 0.0
    last_seen: float = 0.0
    reconnect_at: Optional[float] = None
    offline_since: Optional[float] = None
    marked_failed_at: Optional[float] = None
    failed: bool = False
    cache_version: int = 0
    report_count: int = 0


@dataclass
class RequestRecord:
    request_id: str
    key: str
    pod_uid: str
    network: str
    cni: str
    families: List[str]
    state: str = RequestState.PENDING.value
    created_at: float = 0.0
    deadline: float = 0.0
    alloc_set_id: Optional[str] = None
    attempts: int = 0
    error: Optional[str] = None


@dataclass
class BlockMigration:
    migration_id: str
    block_id: str
    from_cni: str
    to_cni: str
    started_at: float
    completed_at: Optional[float] = None
    status: str = "IN_PROGRESS"
    active_leases: int = 0
    generation: int = 1


@dataclass
class BlockStats:
    block_id: str
    family: str
    cni: str
    owner_cni: str
    state: str
    generation: int
    capacity: int
    used: int
    active: int
    expired: int
    pending: int
    free: int
    utilization: float


@dataclass
class NodeReportResult:
    node_id: str
    accepted_entries: int
    stale_entries_rejected: int
    unknown_entries_rejected: int
    address_conflicts: int
    renewed_allocations: int
    allocations: List[AllocationResult]


@dataclass
class TickResult:
    now: float
    expired: int = 0
    expired_recovered: int = 0
    releases: int = 0
    delete_retries: int = 0
    delete_failures: int = 0
    pruned_allocations: int = 0
    violations: List[str] = field(default_factory=list)


@dataclass
class IPAMMetrics:
    requests: int = 0
    commits: int = 0
    idempotent_hits: int = 0
    duplicate_attempts_blocked: int = 0
    failed: int = 0
    admission_rejected: int = 0
    renewals: int = 0
    expirations: int = 0
    expired_recovered: int = 0
    releases: int = 0
    delete_failures: int = 0
    delete_retries: int = 0
    stale_cache_rejected: int = 0
    unknown_cache_rejected: int = 0
    cache_address_conflicts: int = 0


class RequestGate:
    """Hard bound on concurrent control requests entering the state machine."""

    def __init__(self, max_inflight: int):
        self.max_inflight = max_inflight
        self._semaphore = threading.BoundedSemaphore(max_inflight)
        self._state_lock = threading.Lock()
        self.inflight = 0

    @contextmanager
    def slot(self, timeout: float = 2.0):
        if not self._semaphore.acquire(timeout=timeout):
            raise AdmissionLimit(
                "control request concurrency cap reached: %d" % self.max_inflight
            )
        with self._state_lock:
            self.inflight += 1
        try:
            yield
        finally:
            with self._state_lock:
                self.inflight -= 1
            self._semaphore.release()


DeleteHandler = Callable[[AddressLease, PodAllocation], None]


class IPAMControlPlane:
    """Thread-safe authoritative pool, lease reconciler and cache arbiter."""

    def __init__(
        self,
        blocks: Optional[Sequence[AddressBlock]] = None,
        limits: Optional[IPAMLimits] = None,
        clock: Optional[Clock] = None,
        delete_handler: Optional[DeleteHandler] = None,
        metrics: Optional[IPAMMetrics] = None,
    ):
        self.limits = limits or IPAMLimits()
        self.clock = clock or Clock()
        self.delete_handler = delete_handler
        self.metrics = metrics or IPAMMetrics()
        self._lock = threading.RLock()
        self._blocks: Dict[str, AddressBlock] = {}
        self._address_block: Dict[Tuple[str, str], str] = {}
        for block in blocks if blocks is not None else default_blocks():
            if block.block_id in self._blocks:
                raise ValueError("duplicate block id: %s" % block.block_id)
            self._blocks[block.block_id] = block
            for address in block.addresses:
                key = (block.family, address)
                previous = self._address_block.get(key)
                if previous is not None and previous != block.block_id:
                    raise ValueError(
                        "address %s overlaps blocks %s and %s"
                        % (address, previous, block.block_id)
                    )
                self._address_block[key] = block.block_id

        self._leases: Dict[str, AddressLease] = {}
        self._allocations: Dict[str, PodAllocation] = {}
        self._business_index: Dict[str, str] = {}
        self._address_lease: Dict[Tuple[str, str], str] = {}
        self._requests: "OrderedDict[str, RequestRecord]" = OrderedDict()
        self._nodes: Dict[str, NodeState] = {}
        self._observations: Dict[str, Dict[str, NodeObservation]] = {}
        self._migrations: List[BlockMigration] = []
        self._block_cursor: Dict[Tuple[str, str], int] = {}
        self._reconcile_cursor = 0
        self._gate = RequestGate(self.limits.max_inflight)
        self._next_set_id = 0
        self._memory_bytes = sum(object_size(block) for block in self._blocks.values())
        self._state_version = 0

    def now(self, value: Optional[float] = None) -> float:
        return float(value if value is not None else self.clock.now())

    def memory_usage(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "estimated_bytes": self._memory_bytes,
                "limit_bytes": self.limits.max_state_bytes,
                "allocations": len(self._allocations),
                "leases": len(self._leases),
                "requests": len(self._requests),
                "nodes": len(self._nodes),
                "inflight_requests": self._gate.inflight,
                "max_inflight_requests": self.limits.max_inflight,
            }

    def register_node(self, node_id: str, cni: str = "unknown", now: Optional[float] = None) -> NodeState:
        timestamp = self.now(now)
        with self._lock:
            node = self._nodes.get(node_id)
            if node is None:
                node = NodeState(
                    node_id=node_id,
                    cni=cni,
                    registered_at=timestamp,
                    last_seen=timestamp,
                )
                self._nodes[node_id] = node
                self._observations[node_id] = {}
                self._memory_bytes += object_size(node)
            else:
                node.cni = cni
                node.last_seen = timestamp
            return node

    def disconnect_node(self, node_id: str, now: Optional[float] = None) -> None:
        timestamp = self.now(now)
        with self._lock:
            node = self._nodes[node_id]
            node.online = False
            node.offline_since = timestamp
            node.reconnect_at = None

    def mark_node_failed(self, node_id: str, now: Optional[float] = None) -> None:
        timestamp = self.now(now)
        with self._lock:
            node = self._nodes[node_id]
            node.failed = True
            node.online = False
            node.marked_failed_at = timestamp
            if node.offline_since is None:
                node.offline_since = timestamp

    def allocate(
        self,
        pod_uid: str,
        network: str = "podnet",
        cni: str = "calico",
        families: Sequence[str] = ("ipv4", "ipv6"),
        node_id: Optional[str] = None,
        request_id: Optional[str] = None,
        now: Optional[float] = None,
    ) -> AllocationResult:
        timestamp = self.now(now)
        family_tuple = tuple(families)
        if not family_tuple or any(family not in (Family.IPV4.value, Family.IPV6.value) for family in family_tuple):
            raise ValueError("families must contain only ipv4 and ipv6")
        self.metrics.requests += 1
        try:
            with self._gate.slot(timeout=self.limits.request_gate_timeout_s):
                with self._lock:
                    return self._allocate_locked(
                        pod_uid=pod_uid,
                        network=network,
                        cni=cni,
                        families=family_tuple,
                        node_id=node_id,
                        request_id=request_id,
                        now=timestamp,
                    )
        except AdmissionLimit:
            self.metrics.admission_rejected += 1
            raise

    def _allocate_locked(
        self,
        pod_uid: str,
        network: str,
        cni: str,
        families: Tuple[str, ...],
        node_id: Optional[str],
        request_id: Optional[str],
        now: float,
    ) -> AllocationResult:
        key = business_key(pod_uid, network, cni)
        existing_id = self._business_index.get(key)
        if existing_id is not None:
            existing = self._allocations[existing_id]
            if existing.state != AllocationState.RELEASED.value:
                self.metrics.idempotent_hits += 1
                self.metrics.duplicate_attempts_blocked += 1
                return self._result_locked(existing, idempotent=True)

        if request_id is not None:
            old_request = self._requests.get(request_id)
            if old_request is not None:
                if old_request.state == RequestState.COMMITTED.value and old_request.alloc_set_id:
                    existing = self._allocations[old_request.alloc_set_id]
                    if existing.state != AllocationState.RELEASED.value:
                        self.metrics.idempotent_hits += 1
                        self.metrics.duplicate_attempts_blocked += 1
                        return self._result_locked(existing, idempotent=True)
                if old_request.state == RequestState.PENDING.value and now < old_request.deadline:
                    raise AdmissionLimit("request %s is already in flight" % request_id)
                old_request.state = RequestState.EXPIRED.value

        if len(self._allocations) >= self.limits.max_alloc_sets:
            self.metrics.failed += 1
            raise StateCapacity("max allocation sets reached: %d" % self.limits.max_alloc_sets)

        selected: List[Tuple[str, str, AddressBlock]] = []
        for family in families:
            address, block = self._choose_address_locked(family, cni)
            selected.append((family, address, block))

        self._next_set_id += 1
        alloc_set_id = "alloc-%08d" % self._next_set_id
        actual_request_id = request_id or "req-%s" % alloc_set_id
        request = RequestRecord(
            request_id=actual_request_id,
            key=key,
            pod_uid=pod_uid,
            network=network,
            cni=cni,
            families=list(families),
            state=RequestState.PENDING.value,
            created_at=now,
            deadline=now + max(1.0, self.limits.lease_ttl_s / 5.0),
            attempts=1,
        )
        allocation = PodAllocation(
            alloc_set_id=alloc_set_id,
            key=key,
            pod_uid=pod_uid,
            network=network,
            cni=cni,
            node_id=node_id,
            families=list(families),
            created_at=now,
            updated_at=now,
            version=1,
            state=AllocationState.ACTIVE.value,
            request_id=actual_request_id,
        )
        leases: List[AddressLease] = []
        for family, address, block in selected:
            lease_id = "%s:%s" % (alloc_set_id, family)
            lease = AddressLease(
                lease_id=lease_id,
                alloc_set_id=alloc_set_id,
                family=family,
                address=address,
                block_id=block.block_id,
                cni=cni,
                pod_uid=pod_uid,
                network=network,
                key=key,
                node_id=node_id,
                state=LeaseState.ACTIVE.value,
                version=1,
                fencing_epoch=block.generation,
                created_at=now,
                expires_at=now + self.limits.lease_ttl_s,
                last_renewed_at=now,
            )
            leases.append(lease)
            allocation.lease_ids[family] = lease_id

        added_bytes = object_size(request) + object_size(allocation) + sum(object_size(lease) for lease in leases)
        if self._memory_bytes + added_bytes > self.limits.max_state_bytes:
            self.metrics.failed += 1
            raise StateCapacity(
                "state memory cap exceeded: estimated %d + %d > %d"
                % (self._memory_bytes, added_bytes, self.limits.max_state_bytes)
            )

        self._requests[actual_request_id] = request
        self._evict_requests_locked()
        self._allocations[alloc_set_id] = allocation
        for lease in leases:
            self._leases[lease.lease_id] = lease
            self._address_lease[(lease.family, lease.address)] = lease.lease_id
        self._business_index[key] = alloc_set_id
        request.state = RequestState.COMMITTED.value
        request.alloc_set_id = alloc_set_id
        self._memory_bytes += added_bytes
        self._state_version += 1
        self.metrics.commits += 1
        return self._result_locked(allocation, idempotent=False)

    def _choose_address_locked(self, family: str, cni: str) -> Tuple[str, AddressBlock]:
        matching = [
            block
            for block in self._blocks.values()
            if block.family == family
            and block.owner_cni == cni
            and block.state in ("ACTIVE", "MIGRATING")
        ]
        if not matching:
            raise PoolExhausted("no active block for family=%s cni=%s" % (family, cni))
        cursor_key = (family, cni)
        cursor = self._block_cursor.get(cursor_key, 0) % len(matching)
        ordered = matching[cursor:] + matching[:cursor]
        for block in ordered:
            for address in block.addresses:
                if (family, address) not in self._address_lease:
                    self._block_cursor[cursor_key] = (cursor + 1) % len(matching)
                    return address, block
        self._block_cursor[cursor_key] = (cursor + 1) % len(matching)
        raise PoolExhausted("all addresses are occupied for family=%s cni=%s" % (family, cni))

    def _result_locked(self, allocation: PodAllocation, idempotent: bool = False) -> AllocationResult:
        addresses: Dict[str, str] = {}
        lease_ids: Dict[str, str] = {}
        expires_at = 0.0
        for family, lease_id in allocation.lease_ids.items():
            lease = self._leases[lease_id]
            addresses[family] = lease.address
            lease_ids[family] = lease_id
            expires_at = max(expires_at, lease.expires_at)
        return AllocationResult(
            alloc_set_id=allocation.alloc_set_id,
            key=allocation.key,
            pod_uid=allocation.pod_uid,
            network=allocation.network,
            cni=allocation.cni,
            node_id=allocation.node_id,
            addresses=addresses,
            lease_ids=lease_ids,
            version=allocation.version,
            expires_at=expires_at,
            created_at=allocation.created_at,
            idempotent=idempotent,
            request_id=allocation.request_id,
        )

    def renew_key(
        self,
        key: str,
        now: Optional[float] = None,
        expected_version: Optional[int] = None,
    ) -> AllocationResult:
        timestamp = self.now(now)
        with self._lock:
            alloc_set_id = self._business_index.get(key)
            if alloc_set_id is None:
                raise LeaseFenced("unknown allocation key: %s" % key)
            allocation = self._allocations[alloc_set_id]
            if allocation.state == AllocationState.RELEASED.value:
                raise LeaseFenced("allocation is released: %s" % key)
            if expected_version is not None and expected_version != allocation.version:
                raise StaleVersion(
                    "version mismatch for %s: cache=%d control=%d"
                    % (key, expected_version, allocation.version)
                )
            renewed = self._renew_allocation_locked(allocation, timestamp)
            self.metrics.renewals += renewed
            return self._result_locked(allocation)

    def renew_node(self, node_id: str, now: Optional[float] = None) -> int:
        timestamp = self.now(now)
        with self._lock:
            node = self._nodes.get(node_id)
            if node is None or not node.online:
                raise PartitionError("node %s is not connected" % node_id)
            count = 0
            for allocation in list(self._allocations.values()):
                if allocation.node_id != node_id:
                    continue
                if allocation.state != AllocationState.ACTIVE.value:
                    continue
                count += self._renew_allocation_locked(allocation, timestamp)
            node.last_seen = timestamp
            return count

    def _renew_allocation_locked(self, allocation: PodAllocation, now: float) -> int:
        count = 0
        recovered = 0
        for lease_id in allocation.lease_ids.values():
            lease = self._leases[lease_id]
            if lease.state == LeaseState.RELEASED.value:
                continue
            if lease.state == LeaseState.EXPIRED.value:
                recovered += 1
            lease.state = LeaseState.ACTIVE.value
            lease.expires_at = now + self.limits.lease_ttl_s
            lease.last_renewed_at = now
            lease.renewal_count += 1
            lease.version += 1
            count += 1
        allocation.updated_at = now
        allocation.version += 1
        self.metrics.expired_recovered += recovered
        return count

    def handle_report(self, report: NodeReport) -> NodeReportResult:
        timestamp = self.now(report.reported_at)
        if len(report.entries) > self.limits.max_report_records:
            self.metrics.admission_rejected += 1
            raise AdmissionLimit(
                "node report has %d entries; hard limit is %d"
                % (len(report.entries), self.limits.max_report_records)
            )
        with self._lock:
            node = self._nodes.get(report.node_id)
            if node is None:
                node = NodeState(node_id=report.node_id, registered_at=timestamp, last_seen=timestamp)
                self._nodes[report.node_id] = node
                self._observations[report.node_id] = {}
                self._memory_bytes += object_size(node)

            was_offline = not node.online or node.offline_since is not None
            if was_offline:
                node.reconnect_at = timestamp
            node.online = True
            node.last_seen = timestamp
            node.offline_since = None
            node.cache_version = max(node.cache_version, report.cache_version)
            node.report_count += 1

            previous_observations = self._observations.get(report.node_id, {})
            self._memory_bytes -= sum(
                object_size(item) for item in previous_observations.values()
            )
            observations: Dict[str, NodeObservation] = {}
            for observation in report.observations:
                observation.observed_at = timestamp
                observations[observation.key] = observation
            self._observations[report.node_id] = observations
            self._memory_bytes += sum(object_size(item) for item in report.observations)

            accepted = 0
            stale_rejected = 0
            unknown_rejected = 0
            address_conflicts = 0
            for entry in report.entries:
                auth_id = self._business_index.get(entry.key)
                if auth_id is None and entry.alloc_set_id in self._allocations:
                    auth_id = entry.alloc_set_id
                if auth_id is None:
                    unknown_rejected += 1
                    self.metrics.unknown_cache_rejected += 1
                    continue
                authoritative = self._allocations[auth_id]
                auth_addresses = {
                    family: self._leases[lease_id].address
                    for family, lease_id in authoritative.lease_ids.items()
                }
                if entry.addresses and entry.addresses != auth_addresses:
                    address_conflicts += 1
                    self.metrics.cache_address_conflicts += 1
                stale = (
                    entry.version < authoritative.version
                    or (
                        entry.state == AllocationState.ACTIVE.value
                        and authoritative.state == AllocationState.RELEASED.value
                    )
                )
                if stale or address_conflicts:
                    stale_rejected += 1
                    self.metrics.stale_cache_rejected += 1
                    continue
                accepted += 1

            renewed = 0
            for observation in report.observations:
                auth_id = self._business_index.get(observation.key)
                if auth_id is None:
                    continue
                allocation = self._allocations[auth_id]
                if allocation.state == AllocationState.ACTIVE.value and observation.active:
                    renewed += self._renew_allocation_locked(allocation, timestamp)

            synced = [
                self._result_locked(allocation)
                for allocation in self._allocations.values()
                if allocation.node_id == report.node_id
                and allocation.state != AllocationState.RELEASED.value
            ]
            self._reconcile_all_locked(timestamp)
            return NodeReportResult(
                node_id=report.node_id,
                accepted_entries=accepted,
                stale_entries_rejected=stale_rejected,
                unknown_entries_rejected=unknown_rejected,
                address_conflicts=address_conflicts,
                renewed_allocations=renewed,
                allocations=synced,
            )

    def request_release(self, key: str, now: Optional[float] = None) -> AllocationResult:
        timestamp = self.now(now)
        with self._lock:
            alloc_set_id = self._business_index.get(key)
            if alloc_set_id is None:
                raise LeaseFenced("unknown allocation key: %s" % key)
            allocation = self._allocations[alloc_set_id]
            if allocation.state == AllocationState.RELEASED.value:
                return self._result_locked(allocation)

            observation = None
            if allocation.node_id is not None:
                observation = self._observations.get(allocation.node_id, {}).get(key)
            if observation is not None and not observation.runtime_gone():
                raise UnsafeReleaseError(
                    "refusing release for %s: holder/sandbox/route still observed" % key
                )
            if observation is None:
                raise UnsafeReleaseError(
                    "refusing release for %s: no node runtime confirmation" % key
                )

            allocation.state = AllocationState.DELETING.value
            allocation.updated_at = timestamp
            for lease_id in allocation.lease_ids.values():
                lease = self._leases[lease_id]
                if lease.state == LeaseState.RELEASED.value:
                    continue
                lease.state = LeaseState.RELEASE_PENDING.value
                self._delete_lease_locked(lease, allocation, timestamp)
            return self._result_locked(allocation)

    def tick(self, now: Optional[float] = None, check_invariants: bool = True) -> TickResult:
        timestamp = self.now(now)
        result = TickResult(now=timestamp)
        with self._lock:
            result = self._reconcile_all_locked(timestamp)
            if check_invariants:
                result.violations = self.assert_invariants()
            return result

    def _reconcile_locked(self, now: float) -> TickResult:
        return self._reconcile_all_locked(now)

    def _reconcile_all_locked(self, now: float) -> TickResult:
        result = TickResult(now=now)
        self._expire_requests_locked(now)
        result.pruned_allocations = self._prune_released_locked(now)

        lease_ids = list(self._leases.keys())
        if lease_ids:
            start = self._reconcile_cursor % len(lease_ids)
            ordered_ids = lease_ids[start:] + lease_ids[:start]
            scanned_offset = 0
            processed = 0
            for lease_id in ordered_ids:
                if processed >= self.limits.max_reconcile_batch:
                    break
                scanned_offset += 1
                lease = self._leases.get(lease_id)
                if lease is None or lease.state == LeaseState.RELEASED.value:
                    continue
                allocation = self._allocations.get(lease.alloc_set_id)
                if allocation is None:
                    continue
                processed += 1
                self._reconcile_lease_locked(lease, allocation, now, result)
            self._reconcile_cursor = (start + scanned_offset) % len(lease_ids)
        return result

    def _reconcile_lease_locked(
        self,
        lease: AddressLease,
        allocation: PodAllocation,
        now: float,
        result: TickResult,
    ) -> None:
        if lease.state in (LeaseState.RELEASE_PENDING.value, LeaseState.DEL_FAILED.value):
            result.delete_retries += 1
            self.metrics.delete_retries += 1
            self._delete_lease_locked(lease, allocation, now)
            return

        if lease.state == LeaseState.RESERVED.value:
            if lease.reserved_until is not None and now >= lease.reserved_until:
                lease.state = LeaseState.RELEASE_PENDING.value
                self._delete_lease_locked(lease, allocation, now)
            return

        if lease.state == LeaseState.ACTIVE.value:
            if now <= lease.expires_at:
                return
            lease.state = LeaseState.EXPIRED.value
            result.expired += 1
            self.metrics.expirations += 1

        if lease.state != LeaseState.EXPIRED.value:
            return

        observation = None
        if lease.node_id is not None:
            observation = self._observations.get(lease.node_id, {}).get(lease.key)
        fresh_usage = (
            observation is not None
            and observation.active
            and now - observation.observed_at <= self.limits.observation_fresh_s
        )
        if fresh_usage:
            recovered_leases = self._renew_allocation_locked(allocation, now)
            result.expired_recovered += recovered_leases
            return

        runtime_gone = observation is not None and observation.runtime_gone()
        if allocation.state == AllocationState.DELETING.value or runtime_gone:
            lease.state = LeaseState.RELEASE_PENDING.value
            self._delete_lease_locked(lease, allocation, now)
            return

        node = self._nodes.get(lease.node_id or "")
        if (
            node is not None
            and node.failed
            and node.marked_failed_at is not None
            and now - node.marked_failed_at >= self.limits.dead_node_reclaim_delay_s
        ):
            lease.state = LeaseState.RELEASE_PENDING.value
            self._delete_lease_locked(lease, allocation, now)

    def _delete_lease_locked(
        self,
        lease: AddressLease,
        allocation: PodAllocation,
        now: float,
    ) -> bool:
        try:
            if self.delete_handler is not None:
                self.delete_handler(lease, allocation)
        except Exception as exc:  # simulated or real CNI failure must retain reference
            lease.state = LeaseState.DEL_FAILED.value
            lease.last_error = str(exc)
            self.metrics.delete_failures += 1
            return False

        lease.state = LeaseState.RELEASED.value
        lease.last_error = None
        address_key = (lease.family, lease.address)
        if self._address_lease.get(address_key) == lease.lease_id:
            self._address_lease.pop(address_key, None)
        self.metrics.releases += 1
        if all(
            self._leases[lease_id].state == LeaseState.RELEASED.value
            for lease_id in allocation.lease_ids.values()
        ):
            allocation.state = AllocationState.RELEASED.value
            allocation.released_at = now
            allocation.updated_at = now
        return True

    def _expire_requests_locked(self, now: float) -> None:
        for request in self._requests.values():
            if request.state == RequestState.PENDING.value and now >= request.deadline:
                request.state = RequestState.EXPIRED.value

    def _evict_requests_locked(self) -> None:
        while len(self._requests) > self.limits.max_request_records:
            for request_id, request in self._requests.items():
                if request.state != RequestState.PENDING.value:
                    del self._requests[request_id]
                    self._memory_bytes -= object_size(request)
                    break
            else:
                raise AdmissionLimit("too many pending control requests")

    def _prune_released_locked(self, now: float) -> int:
        cutoff = now - self.limits.released_retention_s
        pruned = 0
        for allocation in list(self._allocations.values()):
            if allocation.state != AllocationState.RELEASED.value:
                continue
            if allocation.released_at is None or allocation.released_at > cutoff:
                continue
            for lease_id in list(allocation.lease_ids.values()):
                lease = self._leases.pop(lease_id, None)
                if lease is not None:
                    address_key = (lease.family, lease.address)
                    if self._address_lease.get(address_key) == lease_id:
                        self._address_lease.pop(address_key, None)
                    self._memory_bytes -= object_size(lease)
            self._allocations.pop(allocation.alloc_set_id, None)
            if self._business_index.get(allocation.key) == allocation.alloc_set_id:
                del self._business_index[allocation.key]
            self._memory_bytes -= object_size(allocation)
            pruned += 1
        return pruned

    def block_stats(self, block_id: str) -> BlockStats:
        with self._lock:
            block = self._blocks[block_id]
            used = active = expired = pending = 0
            for lease in self._leases.values():
                if lease.block_id != block_id or lease.state == LeaseState.RELEASED.value:
                    continue
                used += 1
                if lease.state == LeaseState.ACTIVE.value:
                    active += 1
                elif lease.state == LeaseState.EXPIRED.value:
                    expired += 1
                else:
                    pending += 1
            capacity = block.capacity
            return BlockStats(
                block_id=block.block_id,
                family=block.family,
                cni=block.cni,
                owner_cni=block.owner_cni or block.cni,
                state=block.state,
                generation=block.generation,
                capacity=capacity,
                used=used,
                active=active,
                expired=expired,
                pending=pending,
                free=capacity - used,
                utilization=(used / capacity) if capacity else 0.0,
            )

    def all_block_stats(self) -> List[BlockStats]:
        with self._lock:
            return [self.block_stats(block_id) for block_id in sorted(self._blocks)]

    def pool_utilization(self) -> Dict[str, float]:
        stats = self.all_block_stats()
        capacity = sum(item.capacity for item in stats)
        used = sum(item.used for item in stats)
        by_family: Dict[str, Tuple[int, int]] = {}
        for item in stats:
            family_capacity, family_used = by_family.get(item.family, (0, 0))
            by_family[item.family] = (
                family_capacity + item.capacity,
                family_used + item.used,
            )
        return {
            "utilization": (used / capacity) if capacity else 0.0,
            "used": float(used),
            "capacity": float(capacity),
            "by_family": {
                family: (family_used / family_capacity) if family_capacity else 0.0
                for family, (family_capacity, family_used) in by_family.items()
            },
        }

    def migrate_block(
        self,
        block_id: str,
        target_cni: str,
        now: Optional[float] = None,
    ) -> BlockMigration:
        timestamp = self.now(now)
        with self._lock:
            block = self._blocks[block_id]
            stats = self.block_stats(block_id)
            migration_id = "migration-%04d" % (len(self._migrations) + 1)
            migration = BlockMigration(
                migration_id=migration_id,
                block_id=block_id,
                from_cni=block.owner_cni or block.cni,
                to_cni=target_cni,
                started_at=timestamp,
                active_leases=stats.used,
                generation=block.generation + 1,
            )
            self._migrations.append(migration)
            block.state = "MIGRATING"
            block.generation += 1
            block.migration_id = migration_id
            return migration

    def complete_migration(self, migration_id: str, now: Optional[float] = None) -> BlockMigration:
        timestamp = self.now(now)
        with self._lock:
            migration = next(item for item in self._migrations if item.migration_id == migration_id)
            block = self._blocks[migration.block_id]
            block.owner_cni = migration.to_cni
            block.state = "ACTIVE"
            block.generation += 1
            block.migration_id = None
            migration.status = "COMPLETED"
            migration.completed_at = timestamp
            migration.generation = block.generation
            return migration

    def is_node_converged(self, node_id: str, now: Optional[float] = None) -> Tuple[bool, List[str]]:
        timestamp = self.now(now)
        reasons: List[str] = []
        with self._lock:
            node = self._nodes.get(node_id)
            if node is None:
                return False, ["unknown node"]
            if not node.online:
                reasons.append("node offline")
            for allocation in self._allocations.values():
                if allocation.node_id != node_id:
                    continue
                if allocation.state == AllocationState.DELETING.value:
                    reasons.append("allocation %s deleting" % allocation.alloc_set_id)
                for lease_id in allocation.lease_ids.values():
                    lease = self._leases[lease_id]
                    if lease.state in (
                        LeaseState.EXPIRED.value,
                        LeaseState.RESERVED.value,
                        LeaseState.RELEASE_PENDING.value,
                        LeaseState.DEL_FAILED.value,
                    ):
                        reasons.append(
                            "lease %s state=%s" % (lease.lease_id, lease.state)
                        )
                    if lease.state == LeaseState.ACTIVE.value and lease.expires_at <= timestamp:
                        reasons.append("lease %s expired at check" % lease.lease_id)
            for request in self._requests.values():
                if request.state == RequestState.PENDING.value:
                    reasons.append("request %s pending" % request.request_id)
        return not reasons, reasons

    def assert_invariants(self) -> List[str]:
        violations: List[str] = []
        with self._lock:
            seen_addresses: Dict[Tuple[str, str], str] = {}
            for lease in self._leases.values():
                if lease.state == LeaseState.RELEASED.value:
                    continue
                address_key = (lease.family, lease.address)
                previous = seen_addresses.get(address_key)
                if previous is not None and previous != lease.lease_id:
                    violations.append(
                        "duplicate active address %s/%s: %s and %s"
                        % (lease.family, lease.address, previous, lease.lease_id)
                    )
                seen_addresses[address_key] = lease.lease_id
                indexed = self._address_lease.get(address_key)
                if indexed != lease.lease_id:
                    violations.append(
                        "address index mismatch for %s/%s: lease=%s index=%s"
                        % (lease.family, lease.address, lease.lease_id, indexed)
                    )
                block = self._blocks.get(lease.block_id)
                if block is None or lease.address not in block.addresses:
                    violations.append("lease %s references unknown block/address" % lease.lease_id)

            for address_key, lease_id in self._address_lease.items():
                lease = self._leases.get(lease_id)
                if lease is None or lease.state == LeaseState.RELEASED.value:
                    violations.append("address index points to missing/released lease %s" % lease_id)
                elif (lease.family, lease.address) != address_key:
                    violations.append("address index key mismatch for lease %s" % lease_id)

            seen_business_keys: Dict[str, str] = {}
            for allocation in self._allocations.values():
                if allocation.state == AllocationState.RELEASED.value:
                    continue
                previous = seen_business_keys.get(allocation.key)
                if previous is not None:
                    violations.append(
                        "duplicate active business key %s: %s and %s"
                        % (allocation.key, previous, allocation.alloc_set_id)
                    )
                seen_business_keys[allocation.key] = allocation.alloc_set_id
                for family, lease_id in allocation.lease_ids.items():
                    lease = self._leases.get(lease_id)
                    if lease is None:
                        violations.append("allocation %s missing lease %s" % (allocation.alloc_set_id, lease_id))
                    elif lease.alloc_set_id != allocation.alloc_set_id:
                        violations.append("lease %s does not belong to allocation" % lease_id)
                indexed_set = self._business_index.get(allocation.key)
                if indexed_set != allocation.alloc_set_id:
                    violations.append(
                        "business index mismatch for %s: allocation=%s index=%s"
                        % (allocation.key, allocation.alloc_set_id, indexed_set)
                    )

            for block in self._blocks.values():
                stats = self.block_stats(block.block_id)
                if stats.used > stats.capacity:
                    violations.append("block %s over capacity" % block.block_id)

            if self._memory_bytes > self.limits.max_state_bytes:
                violations.append(
                    "state memory %d exceeds hard cap %d"
                    % (self._memory_bytes, self.limits.max_state_bytes)
                )
        return violations


class PartitionError(IPAMError):
    """A client could not reach the control plane."""


class ResponseLost(IPAMError):
    """The control-plane commit succeeded but the response was lost."""

    def __init__(self, message: str, result: Optional[AllocationResult] = None):
        super().__init__(message)
        self.result = result
