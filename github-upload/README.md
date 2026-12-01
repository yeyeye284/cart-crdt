# CartCRDT

**网络分区下仍可写的分布式购物车。** 三个对等副本，写本地 WAL 立即返回，后台按版本向量做 anti-entropy；商品存在性用 OR-Set（add-wins），数量用 LWW-Register，因此分区期间两端都能写，网络恢复后自动收敛。

> 纯 Python 标准库实现，无需 `pip install`。配套的白底 Web 面板只保留测试相关控件，可直接观察分区、冲突与收敛全过程。

## 亮点

- **分区可写**：写本地 append-only WAL 即返回，不跨副本等 quorum，主动选择 AP。
- **最终收敛**：CRDT 合并满足交换律、结合律、幂等；重复投递、乱序到达、响应丢失都不影响最终结果。
- **不丢用户操作**：删除只撕自己观测到的 tag，并发新增或改数量都会生成新 tag，删除撕不掉（add-wins）。
- **幂等与崩溃恢复**：`op_id` + 客户端 `opId` 防重复；内存丢失靠 WAL 重放，WAL 丢失可向对端拉取。
- **可观测**：Web 面板、并发冲突日志、`/debug/state` 能看到每一步的 op、版本向量和数量来源。
- **可复现**：9 个故障实验自动起停集群，另有覆盖式保存对照实验，全部无需 Docker。

## 快速开始

环境：Python 3.10+，只用标准库。**所有命令都在仓库根目录执行**——不进目录会报 `ModuleNotFoundError: No module named 'scripts'`。

**最省事（Windows）**：双击根目录的 `start_panel.bat`，它会自动切到正确目录并启动三副本。

或者手动执行：

```bash
cd cart-crdt                      # 换成你的本地目录名

python -m unittest discover -s tests -v   # 先确认环境：Ran 23 tests ... OK

python -m scripts.run_cluster            # 终端 1：启动 A/B/C（7101–7103）
```

浏览器打开 <http://127.0.0.1:7101/>，手机默认连 A、电脑默认连 B。面板上可以加购、改数量、删除、切换副本、注入故障，看三个副本如何变化。按 `Ctrl+C` 停止集群。

端口被占用时换一组：`python -m scripts.run_cluster --base-port 7300`，面板随之变为 `http://127.0.0.1:7301/`。

## 三分钟体验：分区并发加购

| 步骤  | 操作  | 应看到的现象 |
| --- | --- | --- |
| 1 基线 | 手机加 `apple`，等 2 秒 | 两端都有 apple，`VV` 里 `A:1` |
| 2 断网 | 点「两端断网（A/B 隔离）」 | 两端状态显示已隔离，VV 互不可比 |
| 3 手机写 | 手机加 `milk` | 手机有、电脑没有 |
| 4 电脑写 | 电脑加 `bread` | 电脑有、手机没有 |
| 5 观察 | 看并发冲突日志 | 出现 `VV 并发` 条目 |
| 6 恢复 | 点「恢复网络」，等 2 秒 | 三端都有 apple + milk + bread |
| 7 核对 C | 把副本下拉切到 C | C 也一致，证明收敛 |

注意：模拟两端同时离线时 **A、B 都要设 `isolated: true`**，只断 A↔B 会经 C 桥接。完整步骤与排查方法见 [docs/运行指南.md](docs/运行指南.md)。

## 核心设计

```
Cart = Map<sku, Item>
Item.presence = OR-Set(tag = op_id)     # 在不在，add-wins
Item.qty      = LWW-Register            # 几件，Timestamp = (lamport, replica)
```

- **OR-Set**：`adds: tag -> sku`，`removed: set<tag>`，合并是两个集合分别求并集。删除只能删“删除方观测到的 tag”，并发 add 的新 tag 不在其中，所以 add 赢。**改数量也会贴一张新 tag**，等于声明“还要这件商品”，因此并发删除撕不掉它。
- **LWW**：比较键只有 `(lamport, replica)`；物理时间 `wall_time` 只用于 UI 展示，不参与合并。
- **版本向量**：`VV[A]` 是已观察到的 A 的最大序号；合并逐分量取 max；不可比才算并发。
- **同步游标**：`sync_vv` 只推进“连续已收到”的前缀；允许 op 乱序应用，缺口由下一轮 anti-entropy 补拉，重复由 `op_id` 去重。

| 保证  | 实现  |
| --- | --- |
| 分区可写 | 写本地 WAL 即返回，不做 quorum |
| 最终一致 | CRDT merge 交换 / 结合 / 幂等 |
| 不丢新加购 | OR-Set add-wins，删除只删观测到的 tag |
| 数量收敛 | LWW `(lamport, replica)`，物理时钟只做展示 |
| 请求幂等 | `op_id` + 客户端 `opId`，重试不重复加购 |
| 崩溃恢复 | WAL + meta 水位：内存丢则重放，WAL 丢则对端拉取 |

## 实验

```bash
python -m scripts.demo_partition      # 分区并发写 → 恢复 → 收敛，几秒完成
python -m scripts.run_experiments     # 9 个故障实验，约 40 秒（T3 故意延迟 10–13s）
python -m scripts.qty_vs_remove       # 改数量 vs 并发删除，输出 PASS：三副本均为 milk ×5
python -m scripts.naive_vs_crdt       # 整份覆盖保存 vs CRDT 对照
```

`run_experiments` 会按“预测 → 注入 → 对照 → 解释”输出，并写入 [docs/experiments/experiment-log.md](docs/experiments/experiment-log.md) 与 `experiment-log.json`。

| Topic | 注入方式 |
| --- | --- |
| 1 副本突然宕机 | 强制终止 C，期间写 A/B，再重启 |
| 2 双向分区 + 重复三次 | `{A}` 与 `{B,C}` 分区，`duplicate_factor=3` |
| 3 延迟乱序到达 | C 对 A 延迟 13s、对 B 延迟 10s，加抖动 |
| 4 重启丢失内存 | 保留 WAL 重启 / 删除 WAL 重启 |
| 5 迁移一半宕机 | 新节点 D 以 `pull_limit=1` 迁移，中途 kill |
| 6 单 key 50% 请求 | 240 个 PATCH，hot 占 120 个，12 并发 |
| 7 两客户端同时 CAS | 隔离后屏障并发 PATCH，恢复合并 |
| 8 时钟倒退 1 分钟 | B `clock_offset_sec=-60` |
| 9 写成功但响应丢失 | `drop_responses=1`，同 `opId` 重试 |

## HTTP API

| 方法  | 路径  | 作用  |
| --- | --- | --- |
| GET | `/cart` | 读本地购物车 + VV + Lamport |
| POST | `/cart/items` | 加购 `{sku, qty, opId?}` |
| PATCH | `/cart/items/{sku}` | 设数量 `{qty, opId?}`（LWW，并贴新 tag） |
| DELETE | `/cart/items/{sku}` | 观测删除 `{opId?}` |
| POST | `/sync` | 副本间 anti-entropy `{from, vv, limit}` |
| GET | `/debug/state` | 内部状态：op 数、WAL、冲突、apply order |
| POST | `/admin/fault` | 故障注入（见下） |
| POST | `/admin/reset` | 清空故障 |
| POST | `/admin/sync` | 立即触发一次同步 |
| GET | `/` | Web 测试面板 |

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

## Docker Compose（可选）

```bash
cd deploy
docker compose up --build
# 面板:              http://localhost:7101
# Toxiproxy admin:   http://localhost:8474
```

副本间流量经过 Toxiproxy 的 6 个方向代理，可用 `python -m scripts.fault.toxiproxy_ctl partition a2b b2a` 等命令做 TCP 层故障。Toxiproxy 官方没有 `duplicate` toxic，消息重复请用应用层 `duplicate_factor`（实验 T2 的做法）。实验默认用 Python 三进程完成，不依赖 Docker。

## 项目结构

```
cart-crdt/
├── src/
│   ├── crdt/                 # 纯 CRDT 核心：version_vector / lww / orset / cart / ops / pn_counter
│   └── server/               # replica（状态+WAL+同步+故障）/ api / storage
├── web/index.html            # 白底双端测试面板
├── tests/                    # 23 个单元测试
├── scripts/
│   ├── run_cluster.py        # 本地三副本
│   ├── demo_partition.py     # 分区并发演示
│   ├── run_experiments.py    # 9 个故障实验
│   ├── qty_vs_remove.py      # 改数量 vs 并发删除
│   ├── naive_vs_crdt.py      # 覆盖式 vs CRDT
│   ├── cart.py               # CLI 客户端
│   ├── cluster.py            # 实验夹具
│   └── fault/toxiproxy_ctl.py
├── deploy/                   # Dockerfile + compose + toxiproxy
├── docs/                     # 运行指南、实验记录
├── start_panel.bat           # Windows 双击启动面板
└── README.md
```

## 设计取舍与局限

- **AP 优先**：写只落本地 WAL 就返回，不保证线性一致；分区期间可能读到旧值，只承诺最终一致 + 同一副本内读己之写。
- **墓碑不回收**：OR-Set 的 removed tag 持续增长；改数量也贴 tag 会让它增长更快。生产环境需要基于 VV 的 GC 或周期快照。
- **客户端幂等只在单副本生效**：换副本重试仍可能产生新 op；生产环境可用全局幂等键或路由粘性。
- **qty 用 LWW**：适合“直接设数量”；若要求“两端各 +1 得到 +2”，需换成已实现的 PN-Counter，代价是不能直接设值、删除后重加需 epoch。
- **无强 CAS**：两端同时改同一 SKU 都会成功，按 LWW 收敛；要 CAS 就得引入共识，与“分区可写”冲突。

## 文档

- [docs/运行指南.md](docs/运行指南.md) — 环境、启动、前端手动实验、全部命令、常见问题
- [docs/experiments/experiment-log.md](docs/experiments/experiment-log.md) — 9 个故障实验的预测/实际输出/解释

> 当前仓库只含代码与运行必需文件。课程报告、答辩 PPT 等静态交付物不在本仓库内。
> 尚未指定开源许可证，公开使用前请在根目录补充 `LICENSE`。
