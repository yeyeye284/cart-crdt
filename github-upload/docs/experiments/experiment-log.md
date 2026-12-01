# 9 个故障场景实验记录

- 生成时间：2026-11-29T17:52:56+00:00
- 总耗时：40.0s
- 环境：Python 3.12.4 / Windows-11-10.0.26100-SP0
- 运行命令：`python -m scripts.run_experiments`

## 汇总

| Topic | 场景 | 结果 | 耗时 |
|---|---|---|---|
| T1 | 一个副本突然宕机 | PASS | 4.1s |
| T2 | 网络双向分区 + 消息被重复发送三次 | PASS | 2.6s |
| T3 | 消息延迟 10 秒后乱序到达 | PASS | 18.2s |
| T4 | 节点重启后丢失内存状态 | PASS | 2.5s |
| T5 | 新节点在数据迁移到一半时宕机 | PASS | 5.4s |
| T6 | 某个 key 占据 50% 的请求（热点） | PASS | 3.0s |
| T7 | 两个客户端同时执行 CAS | PASS | 1.4s |
| T8 | 系统时间突然倒退一分钟 | PASS | 1.6s |
| T9 | 磁盘写成功，但响应在途中丢失 | PASS | 1.1s |

## T1 · 一个副本突然宕机

**预测**：C 被 kill -9 后，A/B 仍可读写；C 重启后从 WAL 恢复并补齐宕机期间的新 op，不丢数据。

**注入**：对副本 C 执行强制终止（等价 kill -9），期间在 A/B 各写一件商品，随后重启 C。

**预期**：A/B 写入成功；C 重启后三副本收敛，包含全部商品。

**实际输出**：

```text
C 被强制杀掉后 is_running=False
B 写 milk 状态=201，A 写 bread 状态=201
C 宕机期间 A/B：A=apple×2, bread×1, milk×1；B=apple×2, bread×1, milk×1
C 重启后 WAL 行数=3
最终 A=apple×2, bread×1, milk×1
最终 B=apple×2, bread×1, milk×1
最终 C=apple×2, bread×1, milk×1
```

**断言**：

- [x] C 已停止
- [x] A/B 写入均返回 2xx
- [x] A/B 在 C 宕机期间收敛
- [x] 重启后三副本完全一致
- [x] C 包含全部商品

**判定**：PASS

## T2 · 网络双向分区 + 消息被重复发送三次

**预测**：分区期间两端各自可写；恢复后重复投递同一批 op，op_id 去重使结果与只发送一次相同。

**注入**：将 {A} 与 {B,C} 分成两个网络分区，A 写 apple、B 写 milk；恢复前把 A/B 的 /sync 响应设为重复 3 份。

**预期**：三副本最终都有 base/apple/milk；op 总数仍为 3；接收端出现重复丢弃计数。

**实际输出**：

```text
分区时 A=apple×2, base×1；B=base×1, milk×1
写入状态：A add apple=201，B add milk=201
恢复后 A=apple×2, base×1, milk×1
恢复后 B=apple×2, base×1, milk×1
恢复后 C=apple×2, base×1, milk×1
每副本 op 数={'A': 3, 'B': 3, 'C': 3}
重复丢弃计数增量={'A': 2, 'B': 2, 'C': 2}
```

**断言**：

- [x] 分区期间 A 看不到 milk
- [x] 分区期间 B 看不到 apple
- [x] A/B 写入均返回 2xx
- [x] 恢复后三副本一致
- [x] 最终商品集合正确
- [x] 没有重复写入 op log（每副本 3 条）
- [x] 重复投递被去重

**判定**：PASS

## T3 · 消息延迟 10 秒后乱序到达

**预测**：C 在延迟窗口内读到旧值；op 乱序应用后，CRDT 的交换律保证最终结果与顺序无关。

**注入**：让 C 对 A 的 op 延迟 13s、对 B 的 op 延迟 10s，并叠加 0–1.2s 抖动；期间在 A/B 各写 3 件商品。

**预期**：2 秒时 C 仍是旧状态；约 15 秒后 C 与 A/B 完全收敛；C 的 apply_order 与序号顺序不同。

**实际输出**：

```text
t+2s 时 C=base×1（应只有 base）
t+17s 时 C=a0×1, a1×2, a2×3, b0×1, b1×2, b2×3, base×1
C 实际应用顺序=['B:2', 'B:3', 'B:1', 'A:4', 'A:3', 'A:2']
按序号排序=['A:2', 'A:3', 'A:4', 'B:1', 'B:2', 'B:3']
是否乱序=True
最终 A=a0×1, a1×2, a2×3, b0×1, b1×2, b2×3, base×1
```

**断言**：

- [x] 延迟窗口内 C 仍是旧状态
- [x] 最终三副本一致
- [x] C 最终包含全部 7 件商品
- [x] C 的 op 应用顺序被打乱
- [x] A/B 在延迟期间已完成同步

**判定**：PASS

## T4 · 节点重启后丢失内存状态

**预测**：内存状态丢失不会丢数据：WAL 在则重放恢复；连 WAL 也删掉则从对端按 VV 拉全量 op 恢复。

**注入**：先重启 C（保留 WAL），观察状态恢复；再删除 C 的 wal.jsonl，以 --no-sync 启动（先为空），随后开启同步并拉取。

**预期**：第一次重启后 C 立即恢复；清空 WAL 后 C 初始为空，开启同步后恢复全部数据。

**实际输出**：

```text
保留 WAL 重启后 C=apple×2, milk×1
删除 WAL + --no-sync 启动后 C=(空)
开启同步并拉取后 C=apple×2, milk×1
恢复后 C 的 WAL 行数=2
```

**断言**：

- [x] 保留 WAL 重启后 C 立即恢复
- [x] WAL 清空后 C 初始为空
- [x] 开启同步后 C 恢复全部数据
- [x] 三副本最终一致

**判定**：PASS

## T5 · 新节点在数据迁移到一半时宕机

**预测**：迁移按批次拉取并逐条落 WAL；中途宕机后重启，从已持久化的 VV 继续拉剩余部分，不出现半状态。

**注入**：新节点 D 以 pull_limit=1、sync_interval=0.6 加入，迁移 12 条 op；当 D 处于部分迁移状态时强制杀掉并重启。

**预期**：D 被杀时 op 数在 1..11 之间；重启后补齐到 12，四副本状态一致。

**实际输出**：

```text
总 op 数=12
D 被杀时 op 数=3，可见商品数=3
D 重启后 op 数=12，商品=extra0×1, extra1×2, extra2×3, extra3×4, extra4×5, extra5×6, item0×1, item1×2, item2×3, item3×4, item4×5, item5×6
A 商品=extra0×1, extra1×2, extra2×3, extra3×4, extra4×5, extra5×6, item0×1, item1×2, item2×3, item3×4, item4×5, item5×6
```

**断言**：

- [x] D 在部分迁移状态被观测到
- [x] D 重启后 op 数补齐
- [x] D 与 A 商品完全一致
- [x] 四副本深度收敛

**判定**：PASS

## T6 · 某个 key 占据 50% 的请求（热点）

**预测**：读本地、写本地 WAL 不分片，热点 key 的 50% 写请求仍全部成功；瓶颈是单副本锁与 fsync，而不是跨节点协调。

**注入**：在副本 A 上并发发送 240 个 PATCH，其中 120 个落在 hot（50%），另 120 个分散到 4 个 SKU；12 并发。

**预期**：240 个请求全部 2xx；三副本最终对 hot 的数量一致；给出吞吐与 p50/p95。

**实际输出**：

```text
写请求：240（hot=120 / other=120），12 并发，墙钟=0.83s，吞吐=290.5 req/s
成功数=240/240
全部写 p50=18.69ms  p95=48.71ms  mean=30.13ms
hot 写 p50=18.69ms  p95=48.71ms  mean=30.39ms
本地读 p50=15.62ms  p95=16.49ms
最终 hot 数量={'A': 4, 'B': 4, 'C': 4}，qty_ts={'lamport': 245, 'replica': 'A'}
```

**断言**：

- [x] 240 个写请求全部成功
- [x] hot 占 50% 写请求
- [x] 三副本 hot 数量一致
- [x] 深度收敛

**判定**：PASS

## T7 · 两个客户端同时执行 CAS

**预测**：本场景不提供跨副本强 CAS：两端同时 PATCH 都会成功，最终由 LWW 的 (lamport, replica) 收敛到同一值。

**注入**：隔离 A/B 后，用屏障让两端同时 PATCH milk：A 设 qty=5，B 设 qty=9；随后恢复同步。

**预期**：两个请求都返回 2xx（不是 409）；三副本最终 qty 相同，等于 (lamport, replica) 最大的那次写。

**实际输出**：

```text
A PATCH status=200 op=A:2 lamport=2 qty=5
B PATCH status=200 op=B:1 lamport=2 qty=9
LWW 赢家=(lamport=2, replica=B) qty=9
最终三副本 qty={'A': 9, 'B': 9, 'C': 9}，qty_ts={'lamport': 2, 'replica': 'B'}
milk 并发冲突记录数=2
没有返回 409：本服务不提供跨副本强 CAS，两个写都成功。
```

**断言**：

- [x] 两个并发写都返回 2xx
- [x] 三副本最终数量一致
- [x] 最终值等于 LWW 赢家
- [x] 检测到并发冲突（非因果覆盖）

**判定**：PASS

## T8 · 系统时间突然倒退一分钟

**预测**：物理时钟只用于展示；因果由 Lamport + VV 决定，时钟倒退不会改变合并结果。

**注入**：把 B 的时钟偏移设为 -60s；A 先改 qty=2 并同步到 B，随后 B 改 qty=3。

**预期**：B 的 wall_time 比 A 早约 60s，但 B 的 Lamport 更大，最终三副本 qty=3。

**实际输出**：

```text
A wall_time=2026-11-29T17:52:54.140Z lamport=2
B wall_time=2026-11-29T17:51:54.447Z lamport=3
B wall_time 比 A 早 59.69s
server_time 偏差=60.00s
最终 qty={'A': 3, 'B': 3, 'C': 3}，qty_ts={'lamport': 3, 'replica': 'B'}
```

**断言**：

- [x] B 的展示时钟倒退约 60s
- [x] B 的 wall_time 早于 A
- [x] B 的 Lamport 更大并获胜
- [x] 三副本最终 qty=3

**判定**：PASS

## T9 · 磁盘写成功，但响应在途中丢失

**预测**：op 已落 WAL 并应用；客户端用同一 opId 重试命中幂等表，返回 duplicate，不重复加购。

**注入**：A 设置 drop_responses=1；第一次 POST 会被断开连接，随后用同一 opId 重试。另做无 opId 的对照组。

**预期**：第一次连接异常；重试 200/duplicate=true；tea 只有 1 个 tag，op 数不增加；无 opId 重试则产生第二个 tag。

**实际输出**：

```text
第一次 tea 请求 status=0（连接被断开）
A 上 tea 已存在，tags=1，op_count 1->2
同 opId 重试 status=200 duplicate=True，op_count=2
无 opId 对照：第一次 status=0，重试 status=201 duplicate=False
coffee tags=2，op_count 2->4
最终 A=base×1, coffee×1, tea×1
最终 C=base×1, coffee×1, tea×1
```

**断言**：

- [x] 第一次请求连接异常
- [x] tea 实际已落盘
- [x] 重试返回 duplicate
- [x] tea 只应用一次
- [x] 对照组第一次请求连接异常
- [x] 无 opId 重试产生了重复 add tag
- [x] 三副本最终一致

**判定**：PASS
