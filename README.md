# kubernetes-pod-ipam-leak-reconciler

CNI 已为 Pod 分配 IP、但 Pod sandbox 创建失败时，IPAM 记录若没有被
`CNI DEL` 释放，地址会残留在分配账本中。后续另一个 Pod 重启/重建时复用
同一 IP，节点上就会出现重复地址（duplicate address）。本项目用纯离线的
Python 3.8.2 代码复现并分析这个问题，输出**冲突 IP、孤儿 sandbox 和恢复
顺序**，并生成分配账本与回收计划。

## 重要边界：不连接 CNI

本项目是**离线分析与演练工具**，不会执行任何真实的集群操作：

- 不调用真实的 CNI 插件，不执行真实的 `CNI ADD` / `CNI DEL`；
- 不连接 kubelet、容器运行时（CRI）、netns 或 Kubernetes API；
- 不修改节点路由、iptables、接口或 IPAM 数据库。

所有输入都是手工构造的观察快照（`ClusterSnapshot`）：IPAM 分配记录、
sandbox 列表、路由表、存活 Pod UID 集合和节点事件。`SimulatedCniClient`
只在内存中模拟 `CNI DEL` 的成功与超时，用于验证回收编排逻辑。

## 建模的故障链

1. `CNI ADD` 成功，IPAM 写入一条分配记录，Pod UID 与 sandbox ID 被记录；
2. Pod sandbox 创建失败，kubelet 没有完成清理，IPAM 记录变成
   `SANDBOX_FAILED` 但地址未归还；
3. 另一个 Pod（新的 Pod UID）重建时从 IPAM 池拿到同一地址，同一 IP 出现
   两条活跃记录，即冲突 IP；
4. 节点重启（`NODE_REBOOT`）使 generation 递增，旧 sandbox / 旧路由可能
   残留，也可能被运行时清空；
5. `CNI DEL` 超时（`CNI_DEL_TIMEOUT`）时不能丢弃账本引用，必须保留为
   `DEL_FAILED` 并在后续轮次重试。

## 回收安全规则（双门禁）

一条旧分配只有在以下两个条件**同时满足**后才能释放：

- **sandbox 门禁**：该记录自己的 `sandbox_id` 已消失（不存在或
  `REMOVED`）；当记录没有 sandbox ID 时，只校验同 UID/IP 且不新于该记录
  generation 的 sandbox，避免把新 Pod 的 sandbox 误判为旧引用；
- **路由门禁**：属于该旧记录 generation 及更早、同 UID/IP 的路由全部消失。

其余规则：

- 冲突 IP 上的过期记录优先回收，活 Pod 的在用持有者一律 `HOLD_LIVE` 保护；
- 任一门禁不通过则输出 `BLOCKED`，继续保留 IPAM 引用，不进入 DEL；
- `CNI DEL` 失败时记录 `DEL_FAILED`、累加 `del_attempts` 和错误原因，
  下一轮继续重试，直到成功后才标记 `RELEASED` 归还地址；
- 孤儿 sandbox（重启前旧 generation 残留、Pod 已不存在或已 `REMOVED` 但
  对象仍在）排在恢复顺序最前面，提示先由 kubelet GC。

## 输出内容

- 分配账本：`alloc_id / node / pod_uid / sandbox_id / ip / generation /
  del_attempts / 状态`；
- 冲突 IP：地址、所在节点、全部活跃分配 ID、相关 Pod UID、在用持有者；
- 孤儿 sandbox：sandbox ID、归属 Pod、IP 与成因；
- 恢复顺序：孤儿 GC → 门禁检查 → `CNI DEL` → 释放 IP / 阻断 / 保护活 Pod；
- 汇总：本轮已释放 IP、剩余冲突 IP、阻断步骤数与 DEL 失败保留引用数。

## 运行方式

代码仅使用 Python 3.8 标准库（`dataclasses`、`enum`、`abc`、`unittest`），
无第三方依赖。

```bash
# 演示：两轮协调，先阻断再在人工清理/插件恢复后收敛
python3 -m ipam_reconciler

# 单元测试：部分创建失败 + 节点重启
python3 -m unittest discover -s tests -v
```

## 目录结构

```
ipam_reconciler/
  __init__.py        # 公共类型导出
  __main__.py        # python -m ipam_reconciler 入口
  main.py            # 两轮离线演示
  models.py          # 分配、sandbox、路由、节点事件、观察快照
  ledger.py          # IPAM 分配账本与状态流转
  cni.py             # CniClient 抽象与内存模拟客户端（可注入 DEL 失败）
  planner.py         # 冲突/孤儿检测、双门禁与恢复顺序
  report.py          # 中文纯文本报告
  scenario.py        # 演示数据、节点重启与运维清理模拟
tests/
  test_partial_creation.py  # sandbox 创建失败、重复地址、DEL 重试
  test_node_reboot.py       # 节点重启、旧 generation、双门禁、dry-run
```

## 分配状态说明

| 状态 | 含义 |
| --- | --- |
| `ALLOCATED` | IPAM 地址仍被占用 |
| `SANDBOX_FAILED` | 已分配 IP 但 sandbox 创建失败，地址泄漏 |
| `DEL_PENDING` | 已通过门禁，正在执行 `CNI DEL` |
| `DEL_FAILED` | DEL 失败，保留引用并等待重试 |
| `RELEASED` | DEL 成功，地址已归还 IPAM 池 |
