"""Reconciliation planner.

Recovery order and the two release gates live here:

1. orphaned sandboxes are surfaced first so kubelet can garbage collect them;
2. stale allocations on duplicated (conflicting) IPs are recovered first;
3. an IP is only released after BOTH the old sandbox and every route from the
   old generation are confirmed gone;
4. a failed CNI DEL keeps the allocation reference (DEL_FAILED) so the next
   run retries instead of returning the address to the IPAM pool.
"""
from dataclasses import dataclass, field
from enum import Enum
from typing import List, Optional

from .cni import CniClient, CniDeleteError
from .ledger import AllocationLedger
from .models import (
    AllocState,
    Allocation,
    ClusterSnapshot,
    Sandbox,
    SandboxState,
)


class StepAction(str, Enum):
    """Kinds of recovery steps emitted in a reclaim plan."""

    ORPHAN_GC = "ORPHAN_GC"
    GATE_CHECK = "GATE_CHECK"
    CNI_DEL = "CNI_DEL"
    RELEASE_IP = "RELEASE_IP"
    BLOCKED = "BLOCKED"
    HOLD_LIVE = "HOLD_LIVE"


@dataclass
class IpConflict:
    """One address held by more than one active allocation record."""

    ip: str
    node: str
    allocation_ids: List[str]
    pod_uids: List[str]
    live_holder_alloc_id: Optional[str]


@dataclass
class OrphanSandbox:
    """A sandbox that no longer has a valid owner."""

    sandbox_id: str
    node: str
    pod_uid: str
    pod_name: str
    ip: Optional[str]
    reason: str


@dataclass
class RecoveryStep:
    """One ordered entry of the recovery plan."""

    seq: int
    action: StepAction
    node: str
    target: str
    ip: Optional[str]
    detail: str
    blocked: bool = False
    released: bool = False


@dataclass
class ReclaimPlan:
    """Full analysis output for one reconciliation run."""

    conflicts: List[IpConflict]
    remaining_conflicts: List[IpConflict]
    orphans: List[OrphanSandbox]
    steps: List[RecoveryStep] = field(default_factory=list)
    released_ips: List[str] = field(default_factory=list)

    @property
    def blocked_steps(self) -> List[RecoveryStep]:
        return [
            step
            for step in self.steps
            if step.blocked and step.action != StepAction.HOLD_LIVE
        ]

    @property
    def del_failures(self) -> List[RecoveryStep]:
        return [
            step
            for step in self.steps
            if step.blocked and "CNI DEL" in step.detail
        ]


class Reconciler:
    """Builds and optionally executes the recovery plan from snapshots."""

    def __init__(
        self,
        snapshot: ClusterSnapshot,
        ledger: AllocationLedger,
        cni_client: CniClient,
    ):
        self.snapshot = snapshot
        self.ledger = ledger
        self.cni = cni_client

    def find_conflicts(self) -> List[IpConflict]:
        conflicts: List[IpConflict] = []
        active = self.ledger.active()
        addresses = sorted({record.ip for record in active})
        for ip in addresses:
            holders = self.ledger.by_ip(ip)
            if len(holders) < 2:
                continue
            live_holders = self._pick_live_holders(holders)
            conflicts.append(
                IpConflict(
                    ip=ip,
                    node=holders[0].node,
                    allocation_ids=[record.alloc_id for record in holders],
                    pod_uids=[record.pod_uid for record in holders],
                    live_holder_alloc_id=(
                        live_holders[0].alloc_id if live_holders else None
                    ),
                )
            )
        return conflicts

    def _pick_live_holders(self, holders: List[Allocation]) -> List[Allocation]:
        """Order candidate live holders, current-generation sandbox first."""
        live = [
            record
            for record in holders
            if record.pod_uid in self.snapshot.live_pod_uids
        ]

        def rank(record: Allocation) -> tuple:
            sandbox = (
                self.snapshot.find_sandbox(record.sandbox_id)
                if record.sandbox_id
                else None
            )
            sandbox_ready = (
                sandbox is not None
                and sandbox.state == SandboxState.READY
                and sandbox.generation
                == self.snapshot.current_generation(record.node)
            )
            return (
                1 if sandbox_ready else 0,
                1 if record.state == AllocState.ALLOCATED else 0,
                record.generation,
            )

        live.sort(key=rank, reverse=True)
        return live

    def find_orphans(self) -> List[OrphanSandbox]:
        orphans: List[OrphanSandbox] = []
        for sandbox in self.snapshot.sandboxes:
            reason = self._orphan_reason(sandbox)
            if reason is None:
                continue
            orphans.append(
                OrphanSandbox(
                    sandbox_id=sandbox.sandbox_id,
                    node=sandbox.node,
                    pod_uid=sandbox.pod_uid,
                    pod_name=sandbox.pod_name,
                    ip=sandbox.ip,
                    reason=reason,
                )
            )
        return orphans

    def build_plan(self, execute: bool = False) -> ReclaimPlan:
        conflicts = self.find_conflicts()
        orphans = self.find_orphans()
        steps: List[RecoveryStep] = []
        seq = 1

        for orphan in orphans:
            steps.append(
                RecoveryStep(
                    seq=seq,
                    action=StepAction.ORPHAN_GC,
                    node=orphan.node,
                    target=orphan.sandbox_id,
                    ip=orphan.ip,
                    detail="回收孤儿 sandbox：%s" % orphan.reason,
                )
            )
            seq += 1

        conflict_ips = {conflict.ip for conflict in conflicts}
        live_uids = self.snapshot.live_pod_uids
        candidates = [
            record
            for record in self.ledger.active()
            if self._is_stale(record, live_uids)
        ]
        candidates.sort(
            key=lambda record: (
                0 if record.ip in conflict_ips else 1,
                record.node,
                record.generation,
                record.alloc_id,
            )
        )

        released_ips: List[str] = []
        for record in candidates:
            steps.append(
                RecoveryStep(
                    seq=seq,
                    action=StepAction.GATE_CHECK,
                    node=record.node,
                    target=record.alloc_id,
                    ip=record.ip,
                    detail=self._gate_detail(record),
                )
            )
            seq += 1

            sandbox_gone, route_gone = self._gates(record)
            if not (sandbox_gone and route_gone):
                steps.append(
                    RecoveryStep(
                        seq=seq,
                        action=StepAction.BLOCKED,
                        node=record.node,
                        target=record.alloc_id,
                        ip=record.ip,
                        detail=self._blocked_reason(record, sandbox_gone, route_gone),
                        blocked=True,
                    )
                )
                seq += 1
                continue

            steps, seq, released = self._recover(record, steps, seq, execute)
            if released:
                released_ips.append(record.ip)

        for conflict in conflicts:
            if conflict.live_holder_alloc_id is None:
                continue
            holder = self.ledger.get(conflict.live_holder_alloc_id)
            steps.append(
                RecoveryStep(
                    seq=seq,
                    action=StepAction.HOLD_LIVE,
                    node=holder.node,
                    target=holder.alloc_id,
                    ip=holder.ip,
                    detail="保留活 Pod %s 的引用，禁止回收其在用 IP" % holder.pod_uid,
                )
            )
            seq += 1

        return ReclaimPlan(
            conflicts=conflicts,
            remaining_conflicts=self.find_conflicts(),
            orphans=orphans,
            steps=steps,
            released_ips=released_ips,
        )

    def _recover(
        self,
        record: Allocation,
        steps: List[RecoveryStep],
        seq: int,
        execute: bool,
    ) -> tuple:
        if not execute:
            steps.append(
                RecoveryStep(
                    seq=seq,
                    action=StepAction.CNI_DEL,
                    node=record.node,
                    target=record.alloc_id,
                    ip=record.ip,
                    detail="计划执行 CNI DEL 并归还 %s 到 IPAM 池" % record.ip,
                )
            )
            return steps, seq + 1, False

        self.ledger.mark_del_pending(record.alloc_id)
        try:
            self.cni.delete(record)
        except CniDeleteError as exc:
            self.ledger.mark_del_failed(record.alloc_id, str(exc))
            steps.append(
                RecoveryStep(
                    seq=seq,
                    action=StepAction.BLOCKED,
                    node=record.node,
                    target=record.alloc_id,
                    ip=record.ip,
                    detail="CNI DEL 失败，保留引用待重试：%s" % exc,
                    blocked=True,
                )
            )
            return steps, seq + 1, False

        self.ledger.mark_released(record.alloc_id)
        steps.append(
            RecoveryStep(
                seq=seq,
                action=StepAction.RELEASE_IP,
                node=record.node,
                target=record.alloc_id,
                ip=record.ip,
                detail="CNI DEL 成功，IP %s 已释放回 IPAM 池" % record.ip,
                released=True,
            )
        )
        return steps, seq + 1, True

    def _is_stale(self, record: Allocation, live_uids: set) -> bool:
        if record.state in (
            AllocState.SANDBOX_FAILED,
            AllocState.DEL_PENDING,
            AllocState.DEL_FAILED,
        ):
            return True
        if record.pod_uid not in live_uids:
            return True
        if record.generation < self.snapshot.current_generation(record.node):
            return True
        if record.sandbox_id is None:
            return True
        sandbox = self.snapshot.find_sandbox(record.sandbox_id)
        return sandbox is None or sandbox.state != SandboxState.READY

    def _gates(self, record: Allocation) -> tuple:
        return self._sandbox_gone(record), self._route_gone(record)

    def _sandbox_gone(self, record: Allocation) -> bool:
        if record.sandbox_id is not None:
            sandbox = self.snapshot.find_sandbox(record.sandbox_id)
            if sandbox is not None and sandbox.state != SandboxState.REMOVED:
                return False
            return True
        for sandbox in self.snapshot.sandboxes_for(record.node):
            if sandbox.state == SandboxState.REMOVED:
                continue
            if (
                sandbox.pod_uid == record.pod_uid
                and sandbox.ip == record.ip
                and sandbox.generation <= record.generation
            ):
                return False
        return True

    def _route_gone(self, record: Allocation) -> bool:
        for route in self.snapshot.routes_for(record.node):
            if (
                route.owner_ip == record.ip
                and route.pod_uid == record.pod_uid
                and route.generation <= record.generation
            ):
                return False
        return True

    def _gate_detail(self, record: Allocation) -> str:
        sandbox_gone, route_gone = self._gates(record)
        return (
            "门禁检查 sandbox=%s / route=%s（alloc=%s, gen=%s, 状态=%s）"
            % (
                "已消失" if sandbox_gone else "仍存在",
                "已消失" if route_gone else "仍存在",
                record.alloc_id,
                record.generation,
                record.state.value,
            )
        )

    def _blocked_reason(
        self,
        record: Allocation,
        sandbox_gone: bool,
        route_gone: bool,
    ) -> str:
        remaining = []
        if not sandbox_gone:
            remaining.append("旧 sandbox")
        if not route_gone:
            remaining.append("旧路由")
        return "暂缓释放 %s：%s 尚未确认消失，继续保留 IPAM 引用" % (
            record.ip,
            "与".join(remaining),
        )

    def _orphan_reason(self, sandbox: Sandbox) -> Optional[str]:
        if sandbox.state == SandboxState.REMOVED:
            return "sandbox 已标记 REMOVED 但对象仍残留在节点上"
        if sandbox.pod_uid not in self.snapshot.live_pod_uids:
            return "所属 Pod %s 已不存在" % sandbox.pod_uid
        owner = self.snapshot.find_sandbox(sandbox.sandbox_id)
        if owner is not None and owner.generation < self.snapshot.current_generation(
            sandbox.node
        ):
            return "属于重启前旧 generation 的残留 sandbox"
        return None
