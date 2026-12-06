"""Demo entry point: ``python -m ipam_reconciler``.

The run is fully offline. It shows two reconciliation passes:

1. first pass: recover what is safe, block on lingering sandbox/route and keep
   the reference when CNI DEL fails;
2. after simulated operator cleanup and CNI plugin recovery, second pass
   converges: conflicts disappear and every stale IP is released.
"""
from .planner import Reconciler
from .report import render_ledger, render_plan
from .scenario import (
    build_demo,
    simulate_operator_cleanup,
)


def main() -> None:
    snapshot, ledger, cni = build_demo()

    print("# 初始观察快照（纯离线数据，不连接 CNI / kubelet / Kubernetes）\n")
    print(render_ledger(ledger))
    print()

    first = Reconciler(snapshot, ledger, cni).build_plan(execute=True)
    print(render_plan(first))
    print()

    print("--- 运维动作：清理孤儿 sandbox/残留路由，CNI 插件恢复 ---")
    simulate_operator_cleanup(snapshot)
    cni.recover("alloc-d")

    second = Reconciler(snapshot, ledger, cni).build_plan(execute=True)
    print(render_plan(second))
    print()
    print(render_ledger(ledger))


if __name__ == "__main__":
    main()
