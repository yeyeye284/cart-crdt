# CartCRDT · 网络分区下仍可写的分布式购物车

## 1. 架构

3 个对等副本（A/B/C），客户端就近连接；**读本地、写本地 WAL 立即返回**，后台按版本向量做 anti-entropy，把缺失的 op 拉过来；商品存在性用 **OR-Set（add-wins）**，数量用 **LWW-Register（Lamport, replica）**，因此分区期间仍可写（AP），恢复后最终收敛。

| 保证    | 实现                        | 说明                          |
| ----- | ------------------------- | --------------------------- |
| 分区可写  | 写本地 WAL 即返回               | 不做跨副本 quorum，主动选择 AP        |
| 最终一致  | CRDT merge 交换/结合/幂等       | 重复、乱序、重放结果一致                |
| 不丢新加购 | OR-Set add-wins           | 删除只删自己观测到的 add tag          |
| 数量收敛  | LWW `(lamport, replica)`  | 物理时钟只做展示                    |
| 请求幂等  | `op_id` + 客户端 `opId`      | 丢响应重试不重复加购                  |
| 崩溃恢复  | append-only WAL + meta 水位 | 内存丢、WAL 在 → 重放；WAL 丢 → 对端拉取 |

## 2. 快速开始

要求：Python 3.10+，只用标准库。

```bash
cd cart-crdt

# 终端 1：启动 A/B/C 三个副本（端口 7101–7103）
python -m scripts.run_cluster

# 浏览器打开
# http://localhost:7101/
```

另开一个终端，跑“分区—并发编辑—恢复”一键演示：

```bash
python -m scripts.demo_partition
```

验收线：脚本最后打印 `PASS：分区期间可写，恢复后不丢任何一端新增商品`。它会断言：

- 分区时 A 能加 `bread`，B 能加 `coffee`，互相看不到；
- A 删除 `milk`、B 并发重新加购 `milk`，恢复后 `milk` 仍然存在（add-wins）；
- 恢复后三副本商品与数量完全一致。

如果不用 UI，也可以用 CLI 模拟两个客户端：

```bash
# 手机连 A
python -m scripts.cart --server http://127.0.0.1:7101 add apple --qty 2

# 电脑连 B
python -m scripts.cart --server http://127.0.0.1:7102 add milk --qty 1

# 看各自本地购物车
python -m scripts.cart --server http://127.0.0.1:7101 list
python -m scripts.cart --server http://127.0.0.1:7102 list

# 隔离 A，再分别写
python -m scripts.cart --server http://127.0.0.1:7101 fault --isolated
python -m scripts.cart --server http://127.0.0.1:7102 add coffee
python -m scripts.cart --server http://127.0.0.1:7101 add bread

# 恢复
python -m scripts.cart --server http://127.0.0.1:7101 fault --json "{\"isolated\": false}"
```

## 3. 一键跑完 9 个故障 Topic

```bash
python -m scripts.run_experiments
# 只跑其中一个：
python -m scripts.run_experiments --only t3
```

脚本会自动起停临时集群，按“预测 → 注入故障 → 对照结果 → 解释”输出，并写入：

- [docs/experiments/experiment-log.md](docs/experiments/experiment-log.md)
- `docs/experiments/experiment-log.json`

Topic 与注入方式对应：

| Topic          | 注入                                      | 代码位置                   |
| -------------- | --------------------------------------- | ---------------------- |
| 1 副本突然宕机       | 强制终止 C，期间写 A/B，再重启                      | `exp_t1_crash`         |
| 2 双向分区 + 重复三次  | `{A}` 与 `{B,C}` 分区，`duplicate_factor=3` | `exp_t2_duplicate`     |
| 3 延迟 10s 乱序到达  | C 对 A 延迟 13s、对 B 延迟 10s，加抖动             | `exp_t3_delay`         |
| 4 重启丢失内存       | 保留 WAL 重启 / 删除 WAL 重启                   | `exp_t4_memory`        |
| 5 迁移一半宕机       | 新节点 D 以 `pull_limit=1` 迁移，中途 kill       | `exp_t5_migration`     |
| 6 单 key 50% 请求 | 240 个 PATCH，hot 占 120 个，12 并发           | `exp_t6_hotkey`        |
| 7 两客户端同时 CAS   | 隔离后屏障并发 PATCH，恢复合并                      | `exp_t7_cas`           |
| 8 时钟倒退 1 分钟    | B `clock_offset_sec=-60`                | `exp_t8_clock`         |
| 9 写成功但响应丢失     | `drop_responses=1`，同 opId 重试            | `exp_t9_lost_response` |

对照实验“整份覆盖保存 vs CRDT”：

```bash
python -m scripts.naive_vs_crdt
```

## 4. 数据模型与合并规则

```
Cart = Map<sku, Item>
Item.presence = OR-Set(tag = op_id)     # add-wins
Item.qty      = LWW-Register            # Timestamp = (lamport, replica)
```

- **OR-Set**：`adds: tag -> sku`，`removed: set<tag>`；合并就是两个集合分别求并集。删除只能删“删除方观测到的 tag”，并发 add 的新 tag 不在其中，所以 add 赢。
- **LWW**：比较键只有 `(lamport, replica)`；物理时间 `wall_time` 只用于 UI 展示。
- **版本向量**：`VV[A]` 是已观察到的 A 的最大序号；合并逐分量 max；`VV_A ≤ VV_B` 表示因果覆盖，不可比才是并发。
- **同步游标**：`sync_vv` 只推进“连续已收到”的前缀；允许 op 乱序应用，缺口会由下一轮 anti-entropy 补拉，重复由 `op_id` 去重。
- **合并性质**：交换律、结合律、幂等。单元测试对随机排列、重复三份、两两 merge 都做了断言。

## 5. HTTP API

| 方法     | 路径                  | 作用                                   |
| ------ | ------------------- | ------------------------------------ |
| GET    | `/cart`             | 读本地购物车 + VV + Lamport                |
| POST   | `/cart/items`       | 加购 `{sku, qty, opId?}`               |
| PATCH  | `/cart/items/{sku}` | 设数量 `{qty, opId?}`（LWW）              |
| DELETE | `/cart/items/{sku}` | 观测删除 `{opId?}`                       |
| POST   | `/sync`             | 副本间 anti-entropy `{from, vv, limit}` |
| GET    | `/debug/state`      | 内部状态：op 数、WAL、冲突、apply order         |
| POST   | `/admin/fault`      | 故障注入（见下）                             |
| POST   | `/admin/reset`      | 清空故障                                 |
| POST   | `/admin/sync`       | 立即触发一次同步                             |
| GET    | `/`                 | 双端 Web UI                            |

故障字段（`POST /admin/fault`）：

```json
{
  "isolated": true,
  "partition_peers": ["B", "C"],
  "sync_enabled": true,
  "sync_delay_ms": 10000,
  "jitter_ms": 1500,
  "origin_delay_ms": {"A": 13000, "B": 10000},
  "duplicate_factor": 3,
  "drop_responses": 1,
  "clock_offset_sec": -60,
  "pull_limit": 200
}
```

## 6. Docker Compose（三副本 + Toxiproxy）

```bash
cd deploy
docker compose up --build
# UI:              http://localhost:7101
# Toxiproxy admin: http://localhost:8474
```

- 每个副本容器内监听 `7000`，宿主机映射 `7101/7102/7103`；
- 副本之间的 anti-entropy 流量经过 Toxiproxy 的 6 个方向代理；
- 用 `scripts/fault/toxiproxy_ctl.py` 做 TCP 层断网/延迟/重复：

```bash
python -m scripts.fault.toxiproxy_ctl list
python -m scripts.fault.toxiproxy_ctl partition a2b b2a   # 双向分区
python -m scripts.fault.toxiproxy_ctl heal
python -m scripts.fault.toxiproxy_ctl latency a2b 10000 1000
```

Toxiproxy 本身没有 `duplicate` toxic；要做“消息重复三次”，用应用层的
`POST /admin/fault {"duplicate_factor": 3}`（实验 T2 就是这么做的）。

> 本机未安装 Docker，因此交付时用 Python 三进程完成全部实验；`deploy/` 提供等价容器化编排，容器内同样可以用 `/admin/fault` 做应用层故障注入，不依赖 Toxiproxy。

## 7. 测试

```bash
python -m unittest discover -s tests -v
```

覆盖：

- VV 的逐分量 max、交换/结合/幂等、四种比较；
- OR-Set 的 add-wins、观测删除、重复 add 幂等；
- LWW 的 Lamport 决胜、同 Lamport 按 replica 决胜；
- Cart merge 的交换/结合/幂等、随机 op 排列、重复应用；
- PN-Counter 的并发 +1 不丢（报告中作为 qty 的备选方案讨论）。

## 8. 目录结构

```
cart-crdt/
├── src/
│   ├── crdt/                 # 纯 CRDT 核心
│   │   ├── version_vector.py
│   │   ├── lww.py
│   │   ├── orset.py
│   │   ├── cart.py
│   │   ├── ops.py
│   │   └── pn_counter.py
│   └── server/
│       ├── replica.py        # 状态 + WAL + op log + 同步 + 故障
│       ├── api.py            # HTTP 路由
│       ├── storage.py        # WAL / meta
│       └── __main__.py
├── web/index.html            # 手机/电脑双端演示 UI
├── tests/                    # 22 个单元测试
├── scripts/
│   ├── run_cluster.py        # 本地三副本
│   ├── demo_partition.py     # 场景一核心演示
│   ├── run_experiments.py    # 9 个 Topic
│   ├── naive_vs_crdt.py      # 覆盖式 vs CRDT
│   ├── cart.py               # CLI 客户端
│   ├── cluster.py            # 实验夹具
│   └── fault/toxiproxy_ctl.py
├── deploy/                   # Dockerfile + compose + toxiproxy
├── docs/                     # 报告、PPT、架构图、实验记录
└── README.md
```

## 9. 设计取舍与局限

- **AP 优先**：写只落本地 WAL 就返回，不保证线性一致；分区期间不同副本可能读到旧值，只承诺最终一致 + 会话内读己之写（同一副本）。
- **qty 用 LWW**：适合“直接设置数量”；若业务要求“两台设备各 +1 得到 +2”，应改用 PN-Counter（已实现并测试），代价是不能直接设值，且删除后重加需要 epoch。
- **墓碑不回收**：OR-Set 的 removed tag 会持续增长；生产环境需要基于 VV 的 GC 或周期快照。
- **客户端幂等只在单副本生效**：`opId` 去重表随 op 复制到其他副本，但客户端在同步到达前换副本重试仍可能产生新 op；生产环境可用全局幂等键或路由粘性。
- **热点 key**：单副本锁 + WAL fsync 是瓶颈；本场景不做分片，50% 热 key 仍可用，但吞吐受限（实验给出真实数字）。
- **无强 CAS**：两个客户端同时改同一 SKU 都会成功，最终按 LWW 收敛；需要 CAS 时应引入 quorum/共识，这与“分区可写”冲突。
