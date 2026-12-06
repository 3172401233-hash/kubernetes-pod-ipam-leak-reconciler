"""Plain-text rendering of the ledger and the recovery plan (Chinese)."""
from .ledger import AllocationLedger
from .planner import ReclaimPlan, StepAction


def render_ledger(ledger: AllocationLedger) -> str:
    lines = ["=== 分配账本（IPAM allocation ledger）==="]
    header = "%-10s %-6s %-15s %-12s %-10s %-6s %-4s %-9s" % (
        "alloc_id",
        "node",
        "pod_uid",
        "sandbox",
        "ip",
        "gen",
        "尝试",
        "状态",
    )
    lines.append(header)
    lines.append("-" * len(header))
    for record in sorted(ledger.all(), key=lambda item: item.alloc_id):
        lines.append(
            "%-10s %-6s %-15s %-12s %-10s %-6s %-4s %-9s"
            % (
                record.alloc_id,
                record.node,
                record.pod_uid,
                record.sandbox_id or "-",
                record.ip,
                record.generation,
                record.del_attempts,
                record.state.value,
            )
        )
    return "\n".join(lines)


def render_plan(plan: ReclaimPlan) -> str:
    lines = []
    lines.append("=== 冲突 IP（duplicate address）===")
    if not plan.conflicts:
        lines.append("无")
    for conflict in plan.conflicts:
        lines.append(
            "IP %s @ %s：活跃分配 %s（Pod UID %s），在用持有者=%s"
            % (
                conflict.ip,
                conflict.node,
                ", ".join(conflict.allocation_ids),
                ", ".join(conflict.pod_uids),
                conflict.live_holder_alloc_id or "无",
            )
        )

    lines.append("")
    lines.append("=== 孤儿 sandbox（orphan sandbox）===")
    if not plan.orphans:
        lines.append("无")
    for orphan in plan.orphans:
        lines.append(
            "%s @ %s（Pod=%s/%s, IP=%s）：%s"
            % (
                orphan.sandbox_id,
                orphan.node,
                orphan.pod_name,
                orphan.pod_uid,
                orphan.ip or "-",
                orphan.reason,
            )
        )

    lines.append("")
    lines.append("=== 恢复顺序（recovery order）===")
    for step in plan.steps:
        marker = {
            StepAction.ORPHAN_GC: "[GC ]",
            StepAction.GATE_CHECK: "[门 ]",
            StepAction.CNI_DEL: "[DEL]",
            StepAction.RELEASE_IP: "[OK ]",
            StepAction.BLOCKED: "[阻 ]",
            StepAction.HOLD_LIVE: "[保 ]",
        }[step.action]
        lines.append(
            "%2d. %s %s %s ip=%s | %s"
            % (
                step.seq,
                marker,
                step.node,
                step.target,
                step.ip or "-",
                step.detail,
            )
        )

    lines.append("")
    lines.append("=== 汇总 ===")
    lines.append("已释放 IP：%s" % (", ".join(plan.released_ips) or "无"))
    lines.append(
        "剩余冲突 IP：%s"
        % (", ".join(conflict.ip for conflict in plan.remaining_conflicts) or "无")
    )
    blocked = plan.blocked_steps
    lines.append(
        "阻断步骤：%d（其中 CNI DEL 失败保留引用：%d）"
        % (len(blocked), len(plan.del_failures))
    )
    return "\n".join(lines)
