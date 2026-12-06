"""In-memory IPAM allocation ledger.

The ledger is the durable-looking component of the demo: every CNI ADD that
returned an IP is recorded here, including records whose sandbox creation
failed afterwards. Records are only removed after a successful CNI DEL.
"""
from typing import Dict, List, Optional

from .models import AllocState, Allocation


class AllocationLedger:
    """Collection of allocation records indexed for reconciliation."""

    def __init__(self, allocations: Optional[List[Allocation]] = None):
        self._records: Dict[str, Allocation] = {}
        for allocation in allocations or []:
            self.add(allocation)

    def add(self, allocation: Allocation) -> None:
        if allocation.alloc_id in self._records:
            raise ValueError("duplicate allocation id: %s" % allocation.alloc_id)
        self._records[allocation.alloc_id] = allocation

    def get(self, alloc_id: str) -> Allocation:
        return self._records[alloc_id]

    def all(self) -> List[Allocation]:
        return list(self._records.values())

    def active(self) -> List[Allocation]:
        return [record for record in self._records.values() if record.is_active()]

    def by_ip(self, ip: str) -> List[Allocation]:
        return [
            record
            for record in self._records.values()
            if record.ip == ip and record.is_active()
        ]

    def by_pod_uid(self, pod_uid: str) -> List[Allocation]:
        return [
            record
            for record in self._records.values()
            if record.pod_uid == pod_uid and record.is_active()
        ]

    def mark_del_failed(self, alloc_id: str, error: str) -> None:
        record = self._records[alloc_id]
        record.del_attempts += 1
        record.last_error = error
        record.state = AllocState.DEL_FAILED

    def mark_del_pending(self, alloc_id: str) -> None:
        self._records[alloc_id].state = AllocState.DEL_PENDING

    def mark_released(self, alloc_id: str) -> None:
        record = self._records[alloc_id]
        record.state = AllocState.RELEASED
        record.last_error = None
