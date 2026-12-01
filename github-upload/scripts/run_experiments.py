"""跑完 9 个故障实验，按"预测—注入—对照—解释"写实验记录。

运行：python -m scripts.run_experiments（可加 --only t1,t3 / --keep-data）
结果写入 docs/experiments/experiment-log.md 和 .json。
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import random
import shutil
import statistics
import sys
import threading
import time
import traceback
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple

try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass

from .cluster import Cluster, ROOT


@dataclass
class Result:
    key: str
    title: str
    prediction: str
    injection: str
    expected: str
    actual: List[str] = field(default_factory=list)
    checks: List[Tuple[str, bool]] = field(default_factory=list)
    passed: bool = False
    duration: float = 0.0

    def check(self, label: str, ok: bool) -> None:
        self.checks.append((label, bool(ok)))

    def finalize(self) -> "Result":
        self.passed = bool(self.checks) and all(ok for _, ok in self.checks)
        return self

    def to_dict(self) -> dict:
        return {
            "key": self.key,
            "title": self.title,
            "prediction": self.prediction,
            "injection": self.injection,
            "expected": self.expected,
            "actual": self.actual,
            "checks": [{"label": label, "ok": ok} for label, ok in self.checks],
            "passed": self.passed,
            "duration": round(self.duration, 2),
        }


# ---- 工具 ----
def parse_iso(value: str) -> datetime:
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def items_sig(cluster: Cluster, rid: str) -> Dict[str, int]:
    return {item["sku"]: item["qty"] for item in cluster.cart(rid).get("items", [])}


def fmt_sig(sig: Dict[str, int]) -> str:
    if not sig:
        return "(空)"
    return ", ".join(f"{sku}×{qty}" for sku, qty in sorted(sig.items()))


def percentiles(values: List[float]) -> Tuple[float, float, float]:
    if not values:
        return 0.0, 0.0, 0.0
    ordered = sorted(values)
    def pick(p: float) -> float:
        index = min(len(ordered) - 1, int(round((len(ordered) - 1) * p)))
        return ordered[index] * 1000
    return statistics.mean(ordered) * 1000, pick(0.5), pick(0.95)


def status_ok(status: int) -> bool:
    return 200 <= status < 300


# ---- Topic 1 ----
def exp_t1_crash(args) -> Result:
    result = Result(
        key="t1",
        title="一个副本突然宕机",
        prediction="C 被 kill -9 后，A/B 仍可读写；C 重启后从 WAL 恢复并补齐宕机期间的新 op，不丢数据。",
        injection="对副本 C 执行强制终止（等价 kill -9），期间在 A/B 各写一件商品，随后重启 C。",
        expected="A/B 写入成功；C 重启后三副本收敛，包含全部商品。",
    )
    with Cluster(keep_data=args.keep_data) as cluster:
        cluster.add("A", "apple", 2)
        cluster.wait_converged()
        cluster.stop("C", force=True)
        time.sleep(0.25)
        down = not cluster.is_running("C")
        s1, _ = cluster.add("B", "milk", 1)
        s2, _ = cluster.add("A", "bread", 1)
        cluster.wait_converged(["A", "B"], timeout=8)
        ab_sig = {rid: items_sig(cluster, rid) for rid in ("A", "B")}
        cluster.restart("C")
        cluster.wait_converged(timeout=12)
        final = {rid: items_sig(cluster, rid) for rid in ("A", "B", "C")}
        wal_lines = cluster.debug("C")["wal_lines"]
        result.check("C 已停止", down)
        result.check("A/B 写入均返回 2xx", status_ok(s1) and status_ok(s2))
        result.check("A/B 在 C 宕机期间收敛", ab_sig["A"] == ab_sig["B"])
        result.check("重启后三副本完全一致", len(set(map(str, final.values()))) == 1)
        result.check("C 包含全部商品", final["C"] == {"apple": 2, "milk": 1, "bread": 1})
        result.actual = [
            f"C 被强制杀掉后 is_running={not down}",
            f"B 写 milk 状态={s1}，A 写 bread 状态={s2}",
            f"C 宕机期间 A/B：A={fmt_sig(ab_sig['A'])}；B={fmt_sig(ab_sig['B'])}",
            f"C 重启后 WAL 行数={wal_lines}",
            f"最终 A={fmt_sig(final['A'])}",
            f"最终 B={fmt_sig(final['B'])}",
            f"最终 C={fmt_sig(final['C'])}",
        ]
    return result.finalize()


# ---- Topic 2 ----
def exp_t2_duplicate(args) -> Result:
    result = Result(
        key="t2",
        title="网络双向分区 + 消息被重复发送三次",
        prediction="分区期间两端各自可写；恢复后重复投递同一批 op，op_id 去重使结果与只发送一次相同。",
        injection="将 {A} 与 {B,C} 分成两个网络分区，A 写 apple、B 写 milk；恢复前把 A/B 的 /sync 响应设为重复 3 份。",
        expected="三副本最终都有 base/apple/milk；op 总数仍为 3；接收端出现重复丢弃计数。",
    )
    with Cluster(keep_data=args.keep_data) as cluster:
        cluster.add("A", "base", 1)
        cluster.wait_converged()
        dup_before = {rid: cluster.debug(rid)["dupes_ignored"] for rid in ("A", "B", "C")}
        cluster.fault("A", {"isolated": True})
        cluster.fault("B", {"partition_peers": ["A"]})
        time.sleep(0.4)
        sa, _ = cluster.add("A", "apple", 2)
        sb, _ = cluster.add("B", "milk", 1)
        time.sleep(0.4)
        a_during = items_sig(cluster, "A")
        b_during = items_sig(cluster, "B")
        cluster.fault("A", {"duplicate_factor": 3})
        cluster.fault("B", {"duplicate_factor": 3})
        # 只解除分区，保留 duplicate_factor=3，让恢复后的第一批同步真正重复。
        cluster.fault("A", {"isolated": False, "partition_peers": []})
        cluster.fault("B", {"partition_peers": []})
        cluster.wait_converged(timeout=12)
        final = {rid: items_sig(cluster, rid) for rid in ("A", "B", "C")}
        op_counts = {rid: cluster.cart(rid)["op_count"] for rid in ("A", "B", "C")}
        dup_after = {rid: cluster.debug(rid)["dupes_ignored"] for rid in ("A", "B", "C")}
        dup_delta = {
            rid: dup_after[rid] - dup_before[rid] for rid in ("A", "B", "C")
        }
        for rid in ("A", "B", "C"):
            cluster.reset_faults(rid)
        result.check("分区期间 A 看不到 milk", "milk" not in a_during)
        result.check("分区期间 B 看不到 apple", "apple" not in b_during)
        result.check("A/B 写入均返回 2xx", status_ok(sa) and status_ok(sb))
        result.check("恢复后三副本一致", len(set(map(str, final.values()))) == 1)
        result.check(
            "最终商品集合正确",
            final["A"] == {"base": 1, "apple": 2, "milk": 1},
        )
        result.check("没有重复写入 op log（每副本 3 条）", all(v == 3 for v in op_counts.values()))
        result.check(
            "重复投递被去重",
            sum(dup_delta.values()) > 0,
        )
        result.actual = [
            f"分区时 A={fmt_sig(a_during)}；B={fmt_sig(b_during)}",
            f"写入状态：A add apple={sa}，B add milk={sb}",
            f"恢复后 A={fmt_sig(final['A'])}",
            f"恢复后 B={fmt_sig(final['B'])}",
            f"恢复后 C={fmt_sig(final['C'])}",
            f"每副本 op 数={op_counts}",
            f"重复丢弃计数增量={dup_delta}",
        ]
    return result.finalize()


# ---- Topic 3 ----
def exp_t3_delay(args) -> Result:
    result = Result(
        key="t3",
        title="消息延迟 10 秒后乱序到达",
        prediction="C 在延迟窗口内读到旧值；op 乱序应用后，CRDT 的交换律保证最终结果与顺序无关。",
        injection="让 C 对 A 的 op 延迟 13s、对 B 的 op 延迟 10s，并叠加 0–1.2s 抖动；期间在 A/B 各写 3 件商品。",
        expected="2 秒时 C 仍是旧状态；约 15 秒后 C 与 A/B 完全收敛；C 的 apply_order 与序号顺序不同。",
    )
    with Cluster(keep_data=args.keep_data) as cluster:
        cluster.add("A", "base", 1)
        cluster.wait_converged()
        cluster.fault(
            "C",
            {
                "sync_delay_ms": 10000,
                "jitter_ms": 1200,
                "origin_delay_ms": {"A": 13000, "B": 10000},
            },
        )
        op_ids = []
        for index in range(3):
            _, pa = cluster.add("A", f"a{index}", index + 1)
            _, pb = cluster.add("B", f"b{index}", index + 1)
            op_ids.extend([pa["op"]["op_id"], pb["op"]["op_id"]])
        cluster.wait_converged(["A", "B"], timeout=8)
        time.sleep(2.0)
        stale = items_sig(cluster, "C")
        time.sleep(15.0)
        cluster.wait_converged(timeout=10)
        final = {rid: items_sig(cluster, rid) for rid in ("A", "B", "C")}
        apply_order = [entry["op_id"] for entry in cluster.debug("C")["apply_order"]]
        delayed_order = [op_id for op_id in apply_order if op_id in set(op_ids)]
        sorted_order = sorted(
            op_ids, key=lambda value: (value.split(":")[0], int(value.split(":")[1]))
        )
        reordered = delayed_order == list(reversed(sorted_order)) or (
            delayed_order != sorted_order
        )
        result.check("延迟窗口内 C 仍是旧状态", set(stale) == {"base"})
        result.check("最终三副本一致", len(set(map(str, final.values()))) == 1)
        result.check("C 最终包含全部 7 件商品", len(final["C"]) == 7)
        result.check("C 的 op 应用顺序被打乱", reordered)
        result.check("A/B 在延迟期间已完成同步", all(
            len(items_sig(cluster, rid)) == 7 for rid in ("A", "B")
        ))
        result.actual = [
            f"t+2s 时 C={fmt_sig(stale)}（应只有 base）",
            f"t+17s 时 C={fmt_sig(final['C'])}",
            f"C 实际应用顺序={delayed_order}",
            f"按序号排序={sorted_order}",
            f"是否乱序={reordered}",
            f"最终 A={fmt_sig(final['A'])}",
        ]
        cluster.reset_faults("C")
    return result.finalize()


# ---- Topic 4 ----
def exp_t4_memory(args) -> Result:
    result = Result(
        key="t4",
        title="节点重启后丢失内存状态",
        prediction="内存状态丢失不会丢数据：WAL 在则重放恢复；连 WAL 也删掉则从对端按 VV 拉全量 op 恢复。",
        injection="先重启 C（保留 WAL），观察状态恢复；再删除 C 的 wal.jsonl，以 --no-sync 启动（先为空），随后开启同步并拉取。",
        expected="第一次重启后 C 立即恢复；清空 WAL 后 C 初始为空，开启同步后恢复全部数据。",
    )
    with Cluster(keep_data=args.keep_data) as cluster:
        cluster.add("A", "apple", 2)
        cluster.add("B", "milk", 1)
        cluster.wait_converged()
        cluster.restart("C")
        after_wal = items_sig(cluster, "C")
        cluster.restart("C", wipe_wal=True, extra_args=["--no-sync"])
        immediate = items_sig(cluster, "C")
        cluster.fault("C", {"sync_enabled": True})
        cluster.post("C", "/admin/sync", {})
        cluster.wait_converged(timeout=12)
        after_pull = items_sig(cluster, "C")
        wal_lines = cluster.debug("C")["wal_lines"]
        result.check("保留 WAL 重启后 C 立即恢复", after_wal == {"apple": 2, "milk": 1})
        result.check("WAL 清空后 C 初始为空", immediate == {})
        result.check("开启同步后 C 恢复全部数据", after_pull == {"apple": 2, "milk": 1})
        result.check("三副本最终一致", cluster.converged())
        result.actual = [
            f"保留 WAL 重启后 C={fmt_sig(after_wal)}",
            f"删除 WAL + --no-sync 启动后 C={fmt_sig(immediate)}",
            f"开启同步并拉取后 C={fmt_sig(after_pull)}",
            f"恢复后 C 的 WAL 行数={wal_lines}",
        ]
    return result.finalize()


# ---- Topic 5 ----
def exp_t5_migration(args) -> Result:
    result = Result(
        key="t5",
        title="新节点在数据迁移到一半时宕机",
        prediction="迁移按批次拉取并逐条落 WAL；中途宕机后重启，从已持久化的 VV 继续拉剩余部分，不出现半状态。",
        injection="新节点 D 以 pull_limit=1、sync_interval=0.6 加入，迁移 12 条 op；当 D 处于部分迁移状态时强制杀掉并重启。",
        expected="D 被杀时 op 数在 1..11 之间；重启后补齐到 12，四副本状态一致。",
    )
    cluster = Cluster(
        replicas=("A", "B", "C", "D"),
        keep_data=args.keep_data,
    )
    try:
        cluster.start(["A", "B", "C"])
        for index in range(6):
            cluster.add("A", f"item{index}", index + 1)
            cluster.add("B", f"extra{index}", index + 1)
        cluster.wait_converged(["A", "B", "C"], timeout=10)
        total = cluster.cart("A")["op_count"]
        cluster.start(
            ["D"],
            extra_args={"D": ["--pull-limit", "1", "--sync-interval", "0.6"]},
        )
        deadline = time.time() + 12
        partial: Optional[int] = None
        while time.time() < deadline:
            try:
                count = cluster.debug("D")["op_count"]
            except Exception:
                count = 0
            if 0 < count < total:
                partial = count
                break
            if count >= total:
                break
            time.sleep(0.02)
        partial_items = len(cluster.cart("D").get("items", [])) if partial else 0
        cluster.stop("D", force=True)
        cluster.restart("D")
        cluster.wait_converged(timeout=15)
        final_d = items_sig(cluster, "D")
        final_a = items_sig(cluster, "A")
        final_count = cluster.cart("D")["op_count"]
        result.check("D 在部分迁移状态被观测到", partial is not None and 0 < partial < total)
        result.check("D 重启后 op 数补齐", final_count == total)
        result.check("D 与 A 商品完全一致", final_d == final_a)
        result.check("四副本深度收敛", cluster.converged())
        result.actual = [
            f"总 op 数={total}",
            f"D 被杀时 op 数={partial}，可见商品数={partial_items}",
            f"D 重启后 op 数={final_count}，商品={fmt_sig(final_d)}",
            f"A 商品={fmt_sig(final_a)}",
        ]
    finally:
        cluster.cleanup()
    return result.finalize()


# ---- Topic 6 ----
def exp_t6_hotkey(args) -> Result:
    result = Result(
        key="t6",
        title="某个 key 占据 50% 的请求（热点）",
        prediction="读本地、写本地 WAL 不分片，热点 key 的 50% 写请求仍全部成功；瓶颈是单副本锁与 fsync，而不是跨节点协调。",
        injection="在副本 A 上并发发送 240 个 PATCH，其中 120 个落在 hot（50%），另 120 个分散到 4 个 SKU；12 并发。",
        expected="240 个请求全部 2xx；三副本最终对 hot 的数量一致；给出吞吐与 p50/p95。",
    )
    with Cluster(keep_data=args.keep_data) as cluster:
        skus = ["hot", "other1", "other2", "other3", "other4"]
        for sku in skus:
            cluster.add("A", sku, 1)
        cluster.wait_converged()
        tasks = []
        for index in range(120):
            tasks.append(("hot", index % 9 + 2))
        for index in range(120):
            tasks.append((skus[1 + index % 4], index % 7 + 2))
        random.Random(20261126).shuffle(tasks)
        chunks: List[List[Tuple[str, int]]] = [[] for _ in range(12)]
        for index, task in enumerate(tasks):
            chunks[index % 12].append(task)
        latencies: List[Tuple[str, float, int]] = []
        lock = threading.Lock()
        barrier = threading.Barrier(12)

        def worker(chunk: List[Tuple[str, int]]) -> None:
            barrier.wait()
            local = []
            for sku, qty in chunk:
                started = time.perf_counter()
                status, _ = cluster.set_qty(
                    "A", sku, qty, op_id=f"hot-{uuid.uuid4().hex}"
                )
                elapsed = time.perf_counter() - started
                local.append((sku, elapsed, status))
            with lock:
                latencies.extend(local)

        wall_start = time.perf_counter()
        with ThreadPoolExecutor(max_workers=12) as pool:
            list(pool.map(worker, chunks))
        wall = time.perf_counter() - wall_start
        cluster.wait_converged(timeout=15)
        hot_values = {rid: cluster.items_of(rid)["hot"]["qty"] for rid in ("A", "B", "C")}
        hot_ts = cluster.items_of("A")["hot"]["qty_ts"]
        success = sum(1 for _, _, status in latencies if status_ok(status))
        all_mean, all_p50, all_p95 = percentiles([x[1] for x in latencies])
        hot_lat = [x[1] for x in latencies if x[0] == "hot"]
        hot_mean, hot_p50, hot_p95 = percentiles(hot_lat)
        read_latencies = []
        for _ in range(30):
            started = time.perf_counter()
            cluster.get("A", "/cart")
            read_latencies.append(time.perf_counter() - started)
        read_mean, read_p50, read_p95 = percentiles(read_latencies)
        result.check("240 个写请求全部成功", success == 240)
        result.check("hot 占 50% 写请求", len(hot_lat) == 120)
        result.check("三副本 hot 数量一致", len(set(hot_values.values())) == 1)
        result.check("深度收敛", cluster.converged())
        result.actual = [
            f"写请求：240（hot=120 / other=120），12 并发，墙钟={wall:.2f}s，吞吐={240 / wall:.1f} req/s",
            f"成功数={success}/240",
            f"全部写 p50={all_p50:.2f}ms  p95={all_p95:.2f}ms  mean={all_mean:.2f}ms",
            f"hot 写 p50={hot_p50:.2f}ms  p95={hot_p95:.2f}ms  mean={hot_mean:.2f}ms",
            f"本地读 p50={read_p50:.2f}ms  p95={read_p95:.2f}ms",
            f"最终 hot 数量={hot_values}，qty_ts={hot_ts}",
        ]
    return result.finalize()


# ---- Topic 7 ----
def exp_t7_cas(args) -> Result:
    result = Result(
        key="t7",
        title="两个客户端同时执行 CAS",
        prediction="本场景不提供跨副本强 CAS：两端同时 PATCH 都会成功，最终由 LWW 的 (lamport, replica) 收敛到同一值。",
        injection="隔离 A/B 后，用屏障让两端同时 PATCH milk：A 设 qty=5，B 设 qty=9；随后恢复同步。",
        expected="两个请求都返回 2xx（不是 409）；三副本最终 qty 相同，等于 (lamport, replica) 最大的那次写。",
    )
    with Cluster(keep_data=args.keep_data) as cluster:
        cluster.add("A", "milk", 1)
        cluster.wait_converged()
        cluster.fault("A", {"isolated": True})
        cluster.fault("B", {"partition_peers": ["A"]})
        time.sleep(0.35)
        barrier = threading.Barrier(2)
        responses: Dict[str, Tuple[int, dict]] = {}

        def patch(rid: str, qty: int) -> None:
            barrier.wait()
            responses[rid] = cluster.set_qty(rid, "milk", qty, op_id=f"cas-{rid}")

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(patch, "A", 5), pool.submit(patch, "B", 9)]
            for future in futures:
                future.result()
        cluster.fault("A", {"isolated": False, "partition_peers": []})
        cluster.fault("B", {"partition_peers": []})
        cluster.wait_converged(timeout=12)
        final = {rid: cluster.items_of(rid)["milk"]["qty"] for rid in ("A", "B", "C")}
        final_ts = cluster.items_of("A")["milk"]["qty_ts"]
        candidates = []
        for rid, (status, payload) in sorted(responses.items()):
            op = payload["op"]
            candidates.append((op["lamport"], op["origin"], op["qty"], status, op["op_id"]))
        winner = max(candidates, key=lambda item: (item[0], item[1]))
        conflicts = cluster.debug("A").get("conflicts") + cluster.debug("B").get("conflicts")
        milk_conflicts = [c for c in conflicts if c.get("sku") == "milk"]
        result.check("两个并发写都返回 2xx", all(status_ok(x[3]) for x in candidates))
        result.check("三副本最终数量一致", len(set(final.values())) == 1)
        result.check("最终值等于 LWW 赢家", all(value == winner[2] for value in final.values()))
        result.check("检测到并发冲突（非因果覆盖）", len(milk_conflicts) > 0)
        result.actual = [
            "A PATCH status=%s op=%s lamport=%s qty=%s" % (candidates[0][3], candidates[0][4], candidates[0][0], candidates[0][2]),
            "B PATCH status=%s op=%s lamport=%s qty=%s" % (candidates[1][3], candidates[1][4], candidates[1][0], candidates[1][2]),
            f"LWW 赢家=(lamport={winner[0]}, replica={winner[1]}) qty={winner[2]}",
            f"最终三副本 qty={final}，qty_ts={final_ts}",
            f"milk 并发冲突记录数={len(milk_conflicts)}",
            "没有返回 409：本服务不提供跨副本强 CAS，两个写都成功。",
        ]
    return result.finalize()


# ---- Topic 8 ----
def exp_t8_clock(args) -> Result:
    result = Result(
        key="t8",
        title="系统时间突然倒退一分钟",
        prediction="物理时钟只用于展示；因果由 Lamport + VV 决定，时钟倒退不会改变合并结果。",
        injection="把 B 的时钟偏移设为 -60s；A 先改 qty=2 并同步到 B，随后 B 改 qty=3。",
        expected="B 的 wall_time 比 A 早约 60s，但 B 的 Lamport 更大，最终三副本 qty=3。",
    )
    with Cluster(keep_data=args.keep_data) as cluster:
        cluster.add("A", "milk", 1)
        cluster.wait_converged()
        cluster.fault("B", {"clock_offset_sec": -60})
        _, pa = cluster.set_qty("A", "milk", 2, op_id="clock-a")
        cluster.wait_until(
            lambda: cluster.cart("B")["lamport"] >= 2, timeout=6, message="B 未收到 A 的更新"
        )
        _, pb = cluster.set_qty("B", "milk", 3, op_id="clock-b")
        cluster.wait_converged(timeout=12)
        final = {rid: cluster.items_of(rid)["milk"]["qty"] for rid in ("A", "B", "C")}
        final_ts = cluster.items_of("A")["milk"]["qty_ts"]
        a_time = parse_iso(cluster.cart("A")["server_time"])
        b_time = parse_iso(cluster.cart("B")["server_time"])
        skew = (a_time - b_time).total_seconds()
        a_wall = parse_iso(pa["op"]["wall_time"])
        b_wall = parse_iso(pb["op"]["wall_time"])
        result.check("B 的展示时钟倒退约 60s", 55 <= skew <= 65)
        result.check("B 的 wall_time 早于 A", b_wall < a_wall)
        result.check("B 的 Lamport 更大并获胜", (pb["op"]["lamport"], pb["op"]["origin"]) > (pa["op"]["lamport"], pa["op"]["origin"]))
        result.check("三副本最终 qty=3", all(value == 3 for value in final.values()))
        result.actual = [
            f"A wall_time={pa['op']['wall_time']} lamport={pa['op']['lamport']}",
            f"B wall_time={pb['op']['wall_time']} lamport={pb['op']['lamport']}",
            f"B wall_time 比 A 早 {(a_wall - b_wall).total_seconds():.2f}s",
            f"server_time 偏差={skew:.2f}s",
            f"最终 qty={final}，qty_ts={final_ts}",
        ]
    return result.finalize()


# ---- Topic 9 ----
def exp_t9_lost_response(args) -> Result:
    result = Result(
        key="t9",
        title="磁盘写成功，但响应在途中丢失",
        prediction="op 已落 WAL 并应用；客户端用同一 opId 重试命中幂等表，返回 duplicate，不重复加购。",
        injection="A 设置 drop_responses=1；第一次 POST 会被断开连接，随后用同一 opId 重试。另做无 opId 的对照组。",
        expected="第一次连接异常；重试 200/duplicate=true；tea 只有 1 个 tag，op 数不增加；无 opId 重试则产生第二个 tag。",
    )
    with Cluster(keep_data=args.keep_data) as cluster:
        cluster.add("A", "base", 1)
        cluster.wait_converged()
        before = cluster.cart("A")["op_count"]
        cluster.fault("A", {"drop_responses": 1})
        status1, payload1 = cluster.add(
            "A", "tea", 1, op_id="tea-idem-1", allow_error=True
        )
        cluster.wait_until(
            lambda: "tea" in cluster.items_of("A"), timeout=3, message="tea 未落盘"
        )
        after_first = cluster.cart("A")["op_count"]
        tea_tags = cluster.items_of("A")["tea"]["tags"]
        status2, payload2 = cluster.add("A", "tea", 1, op_id="tea-idem-1")
        after_retry = cluster.cart("A")["op_count"]
        coffee_before = cluster.cart("A")["op_count"]
        cluster.fault("A", {"drop_responses": 1})
        status3, _ = cluster.add("A", "coffee", 1, allow_error=True)
        cluster.wait_until(
            lambda: "coffee" in cluster.items_of("A"), timeout=3, message="coffee 未落盘"
        )
        status4, payload4 = cluster.add("A", "coffee", 1)
        coffee_after = cluster.cart("A")["op_count"]
        coffee_tags = cluster.items_of("A")["coffee"]["tags"]
        cluster.wait_converged(timeout=12)
        final = {rid: items_sig(cluster, rid) for rid in ("A", "B", "C")}
        result.check("第一次请求连接异常", status1 == 0)
        result.check("tea 实际已落盘", "tea" in items_sig(cluster, "A"))
        result.check("重试返回 duplicate", status2 == 200 and payload2.get("duplicate") is True)
        result.check("tea 只应用一次", tea_tags == 1 and after_retry == after_first)
        result.check("对照组第一次请求连接异常", status3 == 0)
        result.check("无 opId 重试产生了重复 add tag", coffee_tags == 2 and coffee_after == coffee_before + 2)
        result.check("三副本最终一致", len(set(map(str, final.values()))) == 1)
        result.actual = [
            f"第一次 tea 请求 status={status1}（连接被断开）",
            f"A 上 tea 已存在，tags={tea_tags}，op_count {before}->{after_first}",
            f"同 opId 重试 status={status2} duplicate={payload2.get('duplicate')}，op_count={after_retry}",
            f"无 opId 对照：第一次 status={status3}，重试 status={status4} duplicate={payload4.get('duplicate')}",
            f"coffee tags={coffee_tags}，op_count {coffee_before}->{coffee_after}",
            f"最终 A={fmt_sig(final['A'])}",
            f"最终 C={fmt_sig(final['C'])}",
        ]
    return result.finalize()


# ---- 运行器 ----
EXPERIMENTS: List[Tuple[str, Callable]] = [
    ("t1", exp_t1_crash),
    ("t2", exp_t2_duplicate),
    ("t3", exp_t3_delay),
    ("t4", exp_t4_memory),
    ("t5", exp_t5_migration),
    ("t6", exp_t6_hotkey),
    ("t7", exp_t7_cas),
    ("t8", exp_t8_clock),
    ("t9", exp_t9_lost_response),
]


def write_reports(results: List[Result], started: datetime) -> Path:
    out_dir = ROOT / "docs" / "experiments"
    out_dir.mkdir(parents=True, exist_ok=True)
    finished = datetime.now(tz=timezone.utc)
    lines = [
        "# 9 个故障场景实验记录",
        "",
        f"- 生成时间：{finished.isoformat(timespec='seconds')}",
        f"- 总耗时：{(finished - started).total_seconds():.1f}s",
        f"- 环境：Python {platform.python_version()} / {platform.platform()}",
        "- 运行命令：`python -m scripts.run_experiments`",
        "",
        "## 汇总",
        "",
        "| Topic | 场景 | 结果 | 耗时 |",
        "|---|---|---|---|",
    ]
    for result in results:
        lines.append(
            f"| {result.key.upper()} | {result.title} | "
            f"{'PASS' if result.passed else 'FAIL'} | {result.duration:.1f}s |"
        )
    lines.append("")
    for result in results:
        lines.extend(
            [
                f"## {result.key.upper()} · {result.title}",
                "",
                f"**预测**：{result.prediction}",
                "",
                f"**注入**：{result.injection}",
                "",
                f"**预期**：{result.expected}",
                "",
                "**实际输出**：",
                "",
                "```text",
                *result.actual,
                "```",
                "",
                "**断言**：",
                "",
            ]
        )
        for label, ok in result.checks:
            lines.append(f"- [{'x' if ok else ' '}] {label}")
        lines.extend(
            [
                "",
                f"**判定**：{'PASS' if result.passed else 'FAIL'}",
                "",
            ]
        )
    path = out_dir / "experiment-log.md"
    path.write_text("\n".join(lines), encoding="utf-8")
    (out_dir / "experiment-log.json").write_text(
        json.dumps(
            {
                "generated_at": finished.isoformat(),
                "duration_sec": round((finished - started).total_seconds(), 2),
                "environment": {
                    "python": platform.python_version(),
                    "platform": platform.platform(),
                },
                "results": [result.to_dict() for result in results],
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    return path


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="运行 9 个故障场景实验")
    parser.add_argument(
        "--only",
        default=None,
        help="只跑指定 topic，逗号分隔，例如 t1,t3,t9",
    )
    parser.add_argument("--keep-data", action="store_true", help="保留副本 WAL 与日志")
    args = parser.parse_args(argv)

    selected = set((args.only or "").split(","))
    tasks = [
        (key, func)
        for key, func in EXPERIMENTS
        if not args.only or key in selected
    ]
    if not tasks:
        print(f"没有匹配的实验：{args.only}")
        return 1

    started = datetime.now(tz=timezone.utc)
    results: List[Result] = []
    for key, func in tasks:
        print("\n" + "=" * 78)
        print(f"运行 {key.upper()}：{func.__doc__ or ''}")
        print("=" * 78)
        begin = time.time()
        try:
            result = func(args)
        except Exception as exc:
            result = Result(
                key=key,
                title=key.upper(),
                prediction="(未执行)",
                injection="(未执行)",
                expected="(未执行)",
                actual=[f"{type(exc).__name__}: {exc}", traceback.format_exc()],
                checks=[("实验未抛异常", False)],
            ).finalize()
            print(f"FAIL：{exc}")
            traceback.print_exc()
        result.duration = time.time() - begin
        results.append(result)
        print(f"\n{'PASS' if result.passed else 'FAIL'}  {key.upper()}  {result.title}  ({result.duration:.1f}s)")
        for line in result.actual:
            print("  " + line)
        for label, ok in result.checks:
            print(f"  [{'x' if ok else ' '}] {label}")

    # 兜底：清掉本进程名下可能残留的临时集群目录（Windows 句柄释放偶发延迟）。
    runtime_dir = ROOT / "runtime"
    if runtime_dir.exists():
        for old in runtime_dir.glob(f"cluster-*-{os.getpid()}-*"):
            shutil.rmtree(old, ignore_errors=True)

    path = write_reports(results, started)
    passed = sum(1 for result in results if result.passed)
    print("\n" + "=" * 78)
    print(f"汇总：{passed}/{len(results)} PASS")
    for result in results:
        print(f"  {result.key.upper()}  {'PASS' if result.passed else 'FAIL'}  {result.title}")
    print(f"\n实验记录已写入：{path}")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
