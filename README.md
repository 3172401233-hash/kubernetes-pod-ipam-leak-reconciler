# kubernetes-pod-ipam-leak-reconciler

CNI 已为 Pod 分配 IP、但 Pod sandbox 创建失败时，IPAM 记录若没有被
`CNI DEL` 释放，地址会残留在分配账本中。后续另一个 Pod 重启/重建时复用
同一 IP，节点上就会出现重复地址（duplicate address）。本项目用纯离线的
Python 3.8.2 代码复现并分析这个问题，输出**冲突 IP、孤儿 sandbox 和恢复
顺序**，并生成分配账本与回收计划。

## 强一致地址池与叠加故障验收

在原有“快照对账回收”之外，仓库新增了一套可执行的双栈 IPAM 权威内核和
混沌验收器，用来持续验证多进程分配、重复申请、租约到期、节点长时间离线、
地址块迁移和控制面分区同时发生时的不变量。所有代码仍只使用 Python 标准库；
混沌时间线是确定性虚拟时钟，但并发锁、线程池、`fcntl.flock`、进程池和文件
原子替换都是真实执行的。

### 核心保证

- **业务键幂等**：`(pod_uid, network, cni)` 只对应一个非释放分配集；同一 Pod
  的并发重试、超时重试和响应丢失重试都返回同一个 `alloc_set_id` 与双栈地址。
- **地址级唯一索引**：`(family, address)` 在同一把可重入锁内维护唯一租约
  所有者；分配选择、释放和墓碑剪枝都检查索引所有权，避免旧记录删除时误清新
  持有者索引。
- **过期不等于可分配**：租约到期只从 `ACTIVE` 转到 `EXPIRED`，地址仍保留在
  权威索引中。只有节点新鲜观察证明仍在使用时续期；只有 sandbox/路由消失且
  运行时确认后才进入 `CNI DEL`；死节点必须经过失败标记和隔离宽限。
- **节点缓存服从控制面**：节点报告只作为运行时观察和缓存候选；旧版本、未知
  记录或地址不一致的缓存条目会被拒绝并计数，控制面记录回同步给节点，本地缓存
  不能覆盖新记录。
- **块统计来自账本**：块容量、已用、活跃、过期、待处理和利用率全部由租约记录
  实时聚合；分配器使用地址索引选地址，不依赖可能误判为空的聚合缓存。块迁移
  增加 epoch/迁移记录并保留原租约，迁移前后都执行全局不变量检查。
- **失败引用不丢失**：`CNI DEL` 失败进入 `DEL_FAILED` 并由公平环形对账游标
  重试；过期请求有 TTL 和清理；已释放墓碑在保留期后才可剪枝，且剪枝不会删除
  已被新租约拥有的地址索引。
- **硬上限**：`IPAMLimits` 限制并发控制请求、报告条目、请求记录、分配集、
  单轮对账批和估算状态字节；超限返回 `AdmissionLimit`/`StateCapacity`，不会通过
  清空池、永久冻结或超长租约规避问题。

### 故障与验证映射

| 要求的叠加场景 | 实现与自动检查 |
| --- | --- |
| 多进程分配 | `file_ipam.py` 使用 `flock(LOCK_EX)`、临时文件 `fsync` 和 `os.replace`；验收启动 8 个进程，每进程重复同一共享键并分配 8 个唯一键 |
| 重复申请/响应丢失 | `IPAMControlPlane.allocate` 按业务键和请求 ID 去重；192 个线程同时重试 24 个键，只产生 24 个分配集 |
| 租约过期但仍使用 | 虚拟时钟推进超过 TTL，断言地址不可再分配；节点新鲜 `NodeObservation(active=True)` 后同一租约恢复 `ACTIVE` |
| 节点长离线后恢复 | 节点离线 35s，其中与 20s 控制面分区重叠；恢复报告后测量收敛时间，实测最大约 10.0s，门槛 15s |
| 聚合误判空块/块迁移 | 每 1s 和关键事件执行 `assert_invariants` 与 `block_stats`；4 次跨 CNI 均衡迁移，迁移块活跃租约数保持不变 |
| 本地缓存覆盖新记录 | 构造低版本和错误地址缓存条目；断言被拒绝、控制面版本/地址不变，并回同步权威结果 |
| 分区期重试双地址/保留卡死 | 分区期间请求失败不提交；10 个“提交后响应丢失”任务用同键重试；DEL 注入 2 次失败后重试成功，无残留 `DEL_FAILED` |
| 利用率与 P95 | 每秒采样池利用率；完整时间线最低 82.60%、平均 84.94%，无低于 80% 样本；1000 次顺序分配的故障/基线 P95 比值实测 1.12 |
| 控制请求/状态内存上限 | 并发信号量、报告条目数、记录数和 `estimated_bytes` 均有配置上限，单元测试覆盖超限拒绝 |

### 运行新验收

```bash
# 全部单元/回归测试（标准库 unittest）
python3 -m unittest discover -s tests -v

# 完整三种子混沌 + 并发重试 + 8 进程文件锁 + P95 基准
python3 -m ipam_reconciler.acceptance \
  --output artifacts/ipam-acceptance-report.json

# 快速验收（一个较短混沌种子、4 进程、1000 次基准样本）
python3 -m ipam_reconciler.acceptance --quick

# 真实多进程文件锁 CLI
tmpdir=$(mktemp -d)
python3 -m ipam_reconciler.file_ipam --state "$tmpdir/ipam.json" init
python3 -m ipam_reconciler.file_ipam --state "$tmpdir/ipam.json" \
  allocate --pod demo-pod --key demo-key
python3 -m ipam_reconciler.file_ipam --state "$tmpdir/ipam.json" \
  allocate --pod demo-pod --key demo-key
python3 -m ipam_reconciler.file_ipam --state "$tmpdir/ipam.json" verify
```

本环境最近一次完整验收结果为 `PASS`：17 个 unittest 全部通过；三个混沌种子
（`72424`、`1`、`20261209`）均为零违规，节点恢复收敛时间分别为 9.80s、
10.00s、9.80s；并发检查 192 任务只得到 24 个分配集；多进程检查得到 65/65
预期分配集；最近一次 P95 基线 0.225ms、故障对账 0.201ms、比值 0.89，多次
基准运行比值均低于 1.20。另跑过 12 个
随机种子的 75s 叠加混沌批量回归，全部通过且无不变量违规。机器可读明细见
`artifacts/ipam-acceptance-report.json`。

新增模块：

```text
ipam_reconciler/ipam_core.py      # 权威双栈池、租约状态机、报告仲裁、块迁移、硬上限
ipam_reconciler/chaos.py          # 确定性虚拟时钟混沌场景、并发重试检查和不变量报告
ipam_reconciler/file_ipam.py      # flock + 原子 JSON 的真实多进程存储与 CLI
ipam_reconciler/benchmark.py      # 无故障基线/后台对账 P95 对照
ipam_reconciler/acceptance.py     # 一键验收入口和 JSON 报告
tests/test_ipam_pool.py           # 核心安全语义单元测试
tests/test_ipam_chaos.py          # 叠加故障回归与并发重试
tests/test_file_ipam_multiprocess.py
```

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
