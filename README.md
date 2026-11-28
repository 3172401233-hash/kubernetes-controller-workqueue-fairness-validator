# kubernetes-controller-workqueue-fairness-validator

验证控制器工作队列公平性、退避和重试的**纯本地模拟器**。

## 重要说明：不连接 Kubernetes

本项目**不连接任何 Kubernetes 集群、API server 或 etcd**，也不依赖
`client-go` / `kubernetes` 客户端库。它在本地用 Python 复刻 controller-runtime
工作队列的核心语义（同 key 合并、限速退避重试、worker 崩溃、持久化恢复），
针对"热 key 高频事件占满队列、其他对象被饿死、旧版本重试覆盖新状态"这类
问题做离线公平性校验。所有输入都是调用方构造的事件列表。

## 环境要求

- Python 3.8.2 及以上，仅使用标准库。

## 功能

- 同 key 合并：高频事件合并为单条队列项，版本取最新，防止热 key 占满队列。
- 退避冲突：新事件与未到期退避合并（保留最早到期时间、最高失败次数、最新版本）；
  旧版本重试试图覆盖更新状态时记入 `stale_retries`。
- worker 崩溃：在途项回到队首并记入 `crash_requeues`。
- 持久化恢复：`snapshot` / `restore` 序列化队列状态，恢复顺序为
  在途项（队首）→ 原 FIFO 队列 → 按到期时间排序的退避项。
- 公平性报告：每轮调度记录、队列占用率、被饿对象、错误重试、热 key、恢复顺序。

## 事件模型

```python
from wqfair import Engine

events = [
    {"time": 0.0, "type": "worker_up", "worker": "w1"},
    {"time": 0.0, "type": "enqueue", "key": "deploy/a", "version": 1},
    {"time": 0.5, "type": "enqueue", "key": "deploy/a", "version": 2},  # 合并
    {"time": 1.0, "type": "complete", "worker": "w1", "key": "deploy/a",
     "success": False},  # 失败 -> 指数退避重试
    {"time": 2.0, "type": "worker_crash", "worker": "w1"},
    {"time": 2.0, "type": "snapshot"},   # 持久化队列
    {"time": 3.0, "type": "restore"},    # 恢复并记录恢复顺序
]

engine = Engine(base_delay=1.0, max_delay=32.0, starve_threshold=5.0)
engine.run(events)
report = engine.report()
```

事件类型：`enqueue`（key + version）、`worker_up`、`worker_crash`、
`complete`（worker + key + success）、`snapshot`、`restore`。

## 报告字段

- `rounds`：每轮调度的分配、队列深度、退避深度、逐 key 占用。
- `occupancy`：各 key 在队列 + 处理中槽位的累计占用率。
- `starved`：等待时间超过 `starve_threshold` 的对象（含仍未被服务的）。
- `retries`：每次错误重试的版本、失败次数、退避时长、到期时间。
- `stale_retries`：重试版本落后于已知最新版本的旧状态重试。
- `merges`：同 key 合并记录（队列中 / 处理中 / 退避中）。
- `hot_keys`：处理占比超过 `hot_share` 的热 key。
- `crash_requeues` / `recovery_order`：崩溃重回队列与持久化恢复顺序。

## 运行测试

```bash
python -m unittest
```

测试覆盖：热 key 突发合并与占用、退避冲突与旧版本重试、worker 崩溃与
快照恢复、对象饿死检测。

## 目录结构

- `wqfair/engine.py`：事件驱动的队列模拟引擎与公平性报告。
- `wqfair/persistence.py`：队列快照与恢复顺序。
- `tests/test_workqueue.py`：unittest 测试。
