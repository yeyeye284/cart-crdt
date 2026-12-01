"""副本：本地购物车 + WAL 流水 + 后台补抄 + 故障注入。

写请求先落盘再改内存；后台按版本向量向对端补齐缺失的 op。
"""
from __future__ import annotations

import heapq
import json
import random
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from urllib import error, request

from ..crdt.cart import CartState
from ..crdt.ops import ADD, REMOVE, SET_QTY, Op, make_op_id
from ..crdt.version_vector import VersionVector
from .storage import MetaStore, WAL

DEFAULT_FAULTS = {
    "isolated": False,          # 与所有副本断开（双向分区）
    "partition_peers": [],      # 只与这些副本断开
    "sync_enabled": True,       # 关闭后不拉取、也不接受拉取
    "sync_delay_ms": 0,         # 收到的 op 延迟多少毫秒再应用
    "jitter_ms": 0,             # 在延迟基础上再加 0..jitter 的随机抖动（制造乱序）
    "origin_delay_ms": {},      # 按来源副本覆盖延迟，例如 {"A": 13000, "B": 10000}
    "duplicate_factor": 1,      # /sync 返回的 op 重复几份（模拟重复发送）
    "drop_responses": 0,        # 接下来 N 个写请求：落盘成功但不回响应
    "clock_offset_sec": 0,      # 物理时钟偏移，仅影响展示字段
    "pull_limit": 200,          # 每次 anti-entropy 拉取的 op 上限
}


class Replica:
    def __init__(
        self,
        replica_id: str,
        data_dir: str | Path,
        peers: Optional[Dict[str, str]] = None,
        sync_interval: float = 0.4,
        pull_limit: int = 200,
        sync_enabled: bool = True,
    ):
        self.id = replica_id
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.peers = dict(peers or {})
        self.sync_interval = max(0.1, float(sync_interval))
        self._sync_enabled_arg = bool(sync_enabled)

        self.state = CartState()
        self.wal = WAL(self.data_dir / "wal.jsonl")
        self.meta = MetaStore(self.data_dir / "meta.json", replica_id)

        self.lock = threading.RLock()
        self.cond = threading.Condition(self.lock)
        self.pull_lock = threading.Lock()

        self.op_log: List[Op] = []
        self.seen_op_ids: set[str] = set()
        self.received: Dict[str, set[int]] = {}
        self.sync_vv = VersionVector()
        self.context_vv = VersionVector()
        self.lamport = 0
        self.seq = 0
        self.idempotent: Dict[str, dict] = {}
        self.sku_context: Dict[str, VersionVector] = {}
        self.sku_last: Dict[str, dict] = {}

        self.conflicts: List[dict] = []
        self.apply_order: List[dict] = []
        self.dupes_ignored = 0
        self.applied_count = 0
        self.faults = json.loads(json.dumps(DEFAULT_FAULTS))
        self.faults["pull_limit"] = int(pull_limit)
        self.faults["sync_enabled"] = self._sync_enabled_arg
        self.last_sync: Dict[str, dict] = {
            peer: {"ok": None, "at": None, "ops": 0, "error": None}
            for peer in self.peers
        }

        self._heap: List[Tuple[float, int, Op]] = []
        self._serial = 0
        self._pending: set[str] = set()
        self._stop = threading.Event()
        self._threads: List[threading.Thread] = []

        self._replay()

    # ---- 启动与恢复 ----
    def _replay(self) -> None:
        """开机重放 WAL，重建购物车状态和各类索引。"""
        for op in self.wal.read_all():
            try:
                self._validate_op(op)
                self.state.apply_op(op)
            except Exception:
                continue
            self._restore_index(op)
        for origin, seqs in self.received.items():
            current = 0
            while current + 1 in seqs:
                current += 1
            if current:
                self.sync_vv.observe(origin, current)
        own_max = max(
            (op.seq for op in self.op_log if op.origin == self.id), default=0
        )
        self.seq = max(self.seq, self.meta.seq, own_max)
        self.lamport = max(
            self.lamport,
            self.meta.lamport,
            max((op.lamport for op in self.op_log), default=0),
        )
        self.applied_count = len(self.op_log)
        self.meta.save(seq=self.seq, lamport=self.lamport)

    def _restore_index(self, op: Op) -> None:
        if op.op_id in self.seen_op_ids:
            return
        self.seen_op_ids.add(op.op_id)
        self.op_log.append(op)
        self.received.setdefault(op.origin, set()).add(op.seq)
        self.context_vv.merge_in_place(VersionVector(op.vv))
        self.context_vv.observe(op.origin, op.seq)
        prior = self.sku_context.get(op.sku)
        self.sku_context[op.sku] = (prior or VersionVector()).merged(
            VersionVector(op.vv)
        )
        self.sku_last[op.sku] = {
            "op_id": op.op_id,
            "type": op.type,
            "origin": op.origin,
            "lamport": op.lamport,
            "qty": op.qty,
            "vv": dict(op.vv),
            "wall_time": op.wall_time,
        }
        if op.client_op_id:
            self.idempotent.setdefault(
                op.client_op_id,
                {
                    "op_id": op.op_id,
                    "type": op.type,
                    "sku": op.sku,
                    "qty": op.qty,
                    "tags": list(op.tags),
                },
            )

    def start(self) -> None:
        scheduler = threading.Thread(
            target=self._scheduler_loop, name=f"{self.id}-scheduler", daemon=True
        )
        scheduler.start()
        self._threads.append(scheduler)
        if self.peers:
            syncer = threading.Thread(
                target=self._sync_loop, name=f"{self.id}-sync", daemon=True
            )
            syncer.start()
            self._threads.append(syncer)

    def stop(self) -> None:
        self._stop.set()
        with self.cond:
            self.cond.notify_all()
        for thread in self._threads:
            thread.join(timeout=1.5)
        self.wal.close()

    # ---- 时间 ----
    def physical_now(self) -> str:
        offset = int(self.faults.get("clock_offset_sec", 0))
        dt = datetime.fromtimestamp(time.time() + offset, tz=timezone.utc)
        return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")

    def _now_iso(self) -> str:
        return datetime.now(tz=timezone.utc).isoformat(timespec="milliseconds").replace(
            "+00:00", "Z"
        )

    # ---- 校验 ----
    @staticmethod
    def _validate_op(op: Op) -> None:
        if op.type not in (ADD, SET_QTY, REMOVE):
            raise ValueError(f"未知 op 类型：{op.type}")
        if not op.sku:
            raise ValueError("op.sku 不能为空")
        if op.op_id != make_op_id(op.origin, op.seq):
            raise ValueError("op_id 与 origin/seq 不一致")
        if op.seq <= 0 or op.lamport <= 0:
            raise ValueError("seq/lamport 必须为正数")
        if op.type in (ADD, SET_QTY):
            if op.qty is None or int(op.qty) < 0:
                raise ValueError("add/set_qty 需要非负 qty")
        if op.type == REMOVE and not isinstance(op.tags, tuple):
            raise ValueError("remove.tags 必须是 tuple")

    # ---- 本地写 ----
    def _idempotent_lookup(
        self, client_op_id: Optional[str], signature: dict
    ) -> Optional[dict]:
        if not client_op_id:
            return None
        existing = self.idempotent.get(client_op_id)
        if not existing:
            return None
        for key, value in signature.items():
            if existing.get(key) != value:
                raise ValueError(
                    f"幂等键 {client_op_id} 已用于不同请求（字段 {key} 不一致）"
                )
        return existing

    def _new_local_op(
        self,
        op_type: str,
        sku: str,
        qty: Optional[int] = None,
        tags: Tuple[str, ...] = (),
        client_op_id: Optional[str] = None,
    ) -> Op:
        next_seq = self.seq + 1
        next_lamport = self.lamport + 1
        next_vv = self.context_vv.copy()
        next_vv.increment(self.id)
        op = Op(
            op_id=make_op_id(self.id, next_seq),
            origin=self.id,
            seq=next_seq,
            lamport=next_lamport,
            vv=next_vv.to_dict(),
            type=op_type,
            sku=sku,
            qty=qty,
            tags=tuple(tags),
            client_op_id=client_op_id,
            wall_time=self.physical_now(),
        )
        # 先落盘、再改水位；提交失败就不会留下序号空洞。
        self._commit_locked(op)
        self.seq = next_seq
        self.meta.save(seq=self.seq, lamport=self.lamport)
        return op

    def local_add(self, sku: str, qty: int, client_op_id: Optional[str] = None) -> dict:
        sku = (sku or "").strip()
        if not sku:
            raise ValueError("sku 不能为空")
        if not isinstance(qty, int) or qty < 1:
            raise ValueError("qty 必须是 >=1 的整数")
        with self.lock:
            existing = self._idempotent_lookup(
                client_op_id, {"type": ADD, "sku": sku, "qty": qty}
            )
            if existing:
                return {
                    "duplicate": True,
                    "op": existing,
                    "item": self._item_payload(sku),
                }
            op = self._new_local_op(ADD, sku, qty=int(qty), client_op_id=client_op_id)
            return {
                "duplicate": False,
                "op": op.to_dict(),
                "item": self._item_payload(sku),
            }

    def local_set_qty(
        self, sku: str, qty: int, client_op_id: Optional[str] = None
    ) -> dict:
        sku = (sku or "").strip()
        if not sku:
            raise ValueError("sku 不能为空")
        if not isinstance(qty, int) or qty < 0:
            raise ValueError("qty 必须是 >=0 的整数")
        with self.lock:
            if not self.state.is_present(sku):
                raise KeyError(sku)
            existing = self._idempotent_lookup(
                client_op_id, {"type": SET_QTY, "sku": sku, "qty": qty}
            )
            if existing:
                return {
                    "duplicate": True,
                    "op": existing,
                    "item": self._item_payload(sku),
                }
            op = self._new_local_op(
                SET_QTY, sku, qty=int(qty), client_op_id=client_op_id
            )
            return {
                "duplicate": False,
                "op": op.to_dict(),
                "item": self._item_payload(sku),
            }

    def local_remove(self, sku: str, client_op_id: Optional[str] = None) -> dict:
        sku = (sku or "").strip()
        if not sku:
            raise ValueError("sku 不能为空")
        with self.lock:
            tags = self.state.observed_tags(sku)
            if not tags:
                return {"duplicate": False, "op": None, "removed": 0, "item": None}
            existing = self._idempotent_lookup(
                client_op_id, {"type": REMOVE, "sku": sku}
            )
            if existing:
                return {
                    "duplicate": True,
                    "op": existing,
                    "removed": len(existing.get("tags") or []),
                    "item": self._item_payload(sku),
                }
            op = self._new_local_op(
                REMOVE,
                sku,
                tags=tuple(tags),
                client_op_id=client_op_id,
            )
            return {
                "duplicate": False,
                "op": op.to_dict(),
                "removed": len(tags),
                "item": self._item_payload(sku),
            }

    # ---- 提交 ----
    def _commit_locked(self, op: Op) -> bool:
        """收下一条 op：先去重，再落盘、应用、更新索引。"""
        if op.op_id in self.seen_op_ids:
            self.dupes_ignored += 1
            return False
        self._validate_op(op)

        prior_vv = self.sku_context.get(op.sku)
        prior_last = self.sku_last.get(op.sku)
        concurrent = bool(
            prior_vv
            and prior_vv.counters
            and VersionVector(op.vv).is_concurrent(prior_vv)
        )
        was_present = self.state.is_present(op.sku)

        self.wal.append(op)
        self.state.apply_op(op)

        self.seen_op_ids.add(op.op_id)
        self.op_log.append(op)
        self.received.setdefault(op.origin, set()).add(op.seq)
        self.context_vv.merge_in_place(VersionVector(op.vv))
        self.context_vv.observe(op.origin, op.seq)
        self.lamport = max(self.lamport, op.lamport)
        self._advance_sync_vv(op.origin)
        self.applied_count += 1
        self.apply_order.append(
            {
                "op_id": op.op_id,
                "sku": op.sku,
                "type": op.type,
                "at": self._now_iso(),
                "delay_applied": bool(self.faults.get("sync_delay_ms")),
            }
        )
        if len(self.apply_order) > 60:
            del self.apply_order[:20]

        if concurrent:
            self.conflicts.append(
                self._conflict_entry(op, prior_vv, prior_last, was_present)
            )
            if len(self.conflicts) > 200:
                del self.conflicts[:50]

        self.sku_context[op.sku] = (prior_vv or VersionVector()).merged(
            VersionVector(op.vv)
        )
        self.sku_last[op.sku] = {
            "op_id": op.op_id,
            "type": op.type,
            "origin": op.origin,
            "lamport": op.lamport,
            "qty": op.qty,
            "vv": dict(op.vv),
            "wall_time": op.wall_time,
        }
        if op.client_op_id:
            self.idempotent.setdefault(
                op.client_op_id,
                {
                    "op_id": op.op_id,
                    "type": op.type,
                    "sku": op.sku,
                    "qty": op.qty,
                    "tags": list(op.tags),
                },
            )
        return True

    def _advance_sync_vv(self, origin: str) -> None:
        """只推进连续收到的前缀，缺口留给下一轮补。"""
        current = self.sync_vv.get(origin)
        seqs = self.received.get(origin, set())
        advanced = False
        while current + 1 in seqs:
            current += 1
            advanced = True
        if advanced:
            self.sync_vv.observe(origin, current)

    def _conflict_entry(
        self, op: Op, prior_vv: VersionVector, prior_last: Optional[dict], was_present: bool
    ) -> dict:
        prior_type = (prior_last or {}).get("type")
        if REMOVE in (op.type, prior_type) and ADD in (op.type, prior_type):
            resolution = "OR-Set add-wins：并发 add 的新 tag 未被 remove 观测，商品保留"
        elif REMOVE in (op.type, prior_type) and SET_QTY in (op.type, prior_type):
            resolution = "并发改数量也贴新 tag，remove 撕不到，商品保留；数量按 LWW 决胜"
        elif SET_QTY in (op.type, prior_type):
            resolution = "LWW：按 (lamport, replica) 选出唯一数量赢家"
        elif op.type == ADD and prior_type == ADD:
            resolution = "OR-Set：add 标签求并集，同一 SKU 只显示一次"
        else:
            resolution = "CRDT 合并：各字段按各自规则收敛"
        return {
            "at": self._now_iso(),
            "sku": op.sku,
            "incoming": {
                "op_id": op.op_id,
                "type": op.type,
                "origin": op.origin,
                "lamport": op.lamport,
                "qty": op.qty,
                "vv": dict(op.vv),
            },
            "prior": prior_last,
            "prior_vv": prior_vv.to_dict(),
            "resolution": resolution,
            "was_present": was_present,
            "is_present": self.state.is_present(op.sku),
            "qty_after": self.state.qty_of(op.sku),
        }

    # ---- 远端写 ----
    def _ingest_ops(self, payloads: List[dict]) -> int:
        applied = 0
        with self.lock:
            for payload in payloads:
                try:
                    op = Op.from_dict(payload)
                except Exception:
                    continue
                try:
                    if self._commit_locked(op):
                        applied += 1
                except Exception:
                    continue
        return applied

    def _schedule_ops(self, payloads: List[dict]) -> int:
        """按故障配置把 op 排进定时堆，到点再应用；没延迟就直接应用。"""
        delay_ms = int(self.faults.get("sync_delay_ms", 0))
        jitter_ms = int(self.faults.get("jitter_ms", 0))
        origin_delays = self.faults.get("origin_delay_ms") or {}
        if delay_ms <= 0 and jitter_ms <= 0 and not origin_delays:
            return self._ingest_ops(payloads)
        scheduled = 0
        with self.cond:
            for payload in payloads:
                try:
                    op = Op.from_dict(payload)
                except Exception:
                    continue
                if op.op_id in self.seen_op_ids or op.op_id in self._pending:
                    self.dupes_ignored += 1
                    continue
                base_ms = int(origin_delays.get(op.origin, delay_ms))
                delay = (base_ms + random.randint(0, max(0, jitter_ms))) / 1000.0
                self._serial += 1
                heapq.heappush(
                    self._heap, (time.monotonic() + delay, self._serial, op)
                )
                self._pending.add(op.op_id)
                scheduled += 1
            self.cond.notify_all()
        return scheduled

    def _scheduler_loop(self) -> None:
        while not self._stop.is_set():
            with self.cond:
                while True:
                    if self._stop.is_set():
                        return
                    if not self._heap:
                        self.cond.wait(timeout=0.5)
                        break
                    due, _, op = self._heap[0]
                    delta = due - time.monotonic()
                    if delta > 0:
                        self.cond.wait(timeout=min(delta, 0.5))
                        continue
                    heapq.heappop(self._heap)
                    self._pending.discard(op.op_id)
                    try:
                        self._commit_locked(op)
                    except Exception:
                        pass
                    break

    # ---- 同步 ----
    def _partitioned_with(self, peer: str) -> bool:
        return bool(self.faults.get("isolated")) or peer in set(
            self.faults.get("partition_peers") or []
        )

    def _sync_allowed(self) -> bool:
        return bool(self.faults.get("sync_enabled", True))

    def build_sync_response(
        self, requester: str, vv_payload: dict, limit: int = 200
    ) -> dict:
        """对端报上它连续收到哪，我挑出它缺的 op 回给它。"""
        if not self._sync_allowed() or self._partitioned_with(requester):
            raise PermissionError("partitioned")
        peer_vv = VersionVector.from_dict(vv_payload or {})
        limit = max(1, min(int(limit), 1000))
        with self.lock:
            candidates = [
                op
                for op in self.op_log
                if op.seq > peer_vv.get(op.origin)
            ]
            candidates.sort(key=lambda op: (op.origin, op.seq))
            selected = candidates[:limit]
            factor = max(1, min(int(self.faults.get("duplicate_factor", 1)), 10))
            duplicated = [op.to_dict() for op in selected] * factor
            return {
                "replica": self.id,
                "ops": duplicated,
                "returned": len(selected),
                "duplicated_factor": factor,
                "vv": self.context_vv.to_dict(),
                "sync_vv": self.sync_vv.to_dict(),
            }

    def pull_peer(self, peer: str) -> dict:
        """带着自己的 sync_vv 去对端拉缺失的 op。"""
        if not self._sync_allowed() or self._partitioned_with(peer):
            result = {
                "ok": False,
                "at": self._now_iso(),
                "ops": 0,
                "error": "partitioned",
            }
            self.last_sync[peer] = result
            return result
        url = self.peers.get(peer)
        if not url:
            return {"ok": False, "error": "unknown peer"}
        with self.lock:
            vv_payload = self.sync_vv.to_dict()
            limit = int(self.faults.get("pull_limit", 200))
        body = json.dumps(
            {"from": self.id, "vv": vv_payload, "limit": limit}
        ).encode("utf-8")
        req = request.Request(
            url.rstrip("/") + "/sync",
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        started = time.time()
        try:
            with self.pull_lock:
                with request.urlopen(req, timeout=2.0) as response:
                    payload = json.loads(response.read().decode("utf-8"))
            ops = payload.get("ops") or []
            scheduled_or_applied = self._schedule_ops(ops)
            result = {
                "ok": True,
                "at": self._now_iso(),
                "ops": len(ops),
                "applied": scheduled_or_applied,
                "error": None,
                "duration_ms": round((time.time() - started) * 1000, 1),
            }
        except error.HTTPError as exc:
            result = {
                "ok": False,
                "at": self._now_iso(),
                "ops": 0,
                "error": f"HTTP {exc.code}",
            }
        except (error.URLError, TimeoutError, OSError, json.JSONDecodeError) as exc:
            result = {
                "ok": False,
                "at": self._now_iso(),
                "ops": 0,
                "error": str(exc),
            }
        self.last_sync[peer] = result
        return result

    def _sync_loop(self) -> None:
        while not self._stop.is_set():
            for peer in list(self.peers):
                if self._stop.is_set():
                    break
                self.pull_peer(peer)
            self._stop.wait(self.sync_interval)

    def force_sync(self) -> dict:
        results = {}
        for peer in self.peers:
            results[peer] = self.pull_peer(peer)
        return results

    # ---- 查询 ----
    def _item_payload(self, sku: str) -> Optional[dict]:
        if not self.state.is_present(sku):
            return None
        for item in self.state.visible_items():
            if item["sku"] == sku:
                return item
        return None

    def cart_payload(self) -> dict:
        with self.lock:
            return {
                "replica": self.id,
                "items": self.state.visible_items(),
                "vv": self.context_vv.to_dict(),
                "sync_vv": self.sync_vv.to_dict(),
                "lamport": self.lamport,
                "server_time": self.physical_now(),
                "op_count": len(self.op_log),
                "faults": {
                    "isolated": self.faults.get("isolated"),
                    "partition_peers": self.faults.get("partition_peers"),
                    "sync_delay_ms": self.faults.get("sync_delay_ms"),
                    "duplicate_factor": self.faults.get("duplicate_factor"),
                },
            }

    def health_payload(self) -> dict:
        with self.lock:
            return {
                "status": "ok",
                "replica": self.id,
                "items": len(self.state.visible_items()),
                "vv": self.context_vv.to_dict(),
                "sync_vv": self.sync_vv.to_dict(),
                "lamport": self.lamport,
                "op_count": len(self.op_log),
                "server_time": self.physical_now(),
                "sync_enabled": self._sync_allowed(),
                "isolated": self.faults.get("isolated"),
            }

    def debug_payload(self) -> dict:
        with self.lock:
            return {
                "replica": self.id,
                "items": self.state.visible_items(),
                "state": self.state.to_dict(debug=True),
                "vv": self.context_vv.to_dict(),
                "sync_vv": self.sync_vv.to_dict(),
                "lamport": self.lamport,
                "seq": self.seq,
                "op_count": len(self.op_log),
                "applied_count": self.applied_count,
                "dupes_ignored": self.dupes_ignored,
                "wal_lines": self.wal.line_count(),
                "wal_path": str(self.wal.path),
                "faults": json.loads(json.dumps(self.faults)),
                "peers": dict(self.peers),
                "last_sync": self.last_sync,
                "conflicts": self.conflicts[-10:],
                "apply_order": self.apply_order[-30:],
                "sku_context": {
                    sku: vv.to_dict() for sku, vv in self.sku_context.items()
                },
                "server_time": self.physical_now(),
            }

    def ops_payload(self, limit: int = 100) -> dict:
        with self.lock:
            ops = self.op_log[-max(1, min(limit, 1000)):]
            return {"replica": self.id, "ops": [op.to_dict() for op in ops]}

    # ---- 故障注入 ----
    def set_faults(self, payload: dict) -> dict:
        with self.lock:
            if "partition_peers" in payload:
                value = payload["partition_peers"] or []
                if not isinstance(value, list):
                    raise ValueError("partition_peers 必须是数组")
                self.faults["partition_peers"] = [str(v) for v in value]
            if "origin_delay_ms" in payload:
                value = payload["origin_delay_ms"] or {}
                if not isinstance(value, dict):
                    raise ValueError("origin_delay_ms 必须是对象")
                self.faults["origin_delay_ms"] = {
                    str(k): max(0, int(v)) for k, v in value.items()
                }
            for key in (
                "isolated",
                "sync_enabled",
            ):
                if key in payload:
                    self.faults[key] = bool(payload[key])
            for key in (
                "sync_delay_ms",
                "jitter_ms",
                "duplicate_factor",
                "drop_responses",
                "clock_offset_sec",
                "pull_limit",
            ):
                if key in payload:
                    self.faults[key] = int(payload[key])
            self.faults["sync_delay_ms"] = max(0, self.faults["sync_delay_ms"])
            self.faults["jitter_ms"] = max(0, self.faults["jitter_ms"])
            self.faults["duplicate_factor"] = max(
                1, min(10, self.faults["duplicate_factor"])
            )
            self.faults["drop_responses"] = max(0, self.faults["drop_responses"])
            self.faults["pull_limit"] = max(1, min(1000, self.faults["pull_limit"]))
            self.cond.notify_all()
            return json.loads(json.dumps(self.faults))

    def reset_faults(self) -> dict:
        with self.lock:
            pull_limit = self.faults.get("pull_limit", 200)
            self.faults = json.loads(json.dumps(DEFAULT_FAULTS))
            self.faults["pull_limit"] = pull_limit
            self.faults["sync_enabled"] = self._sync_enabled_arg
            self.cond.notify_all()
            return json.loads(json.dumps(self.faults))

    def should_drop_response(self) -> bool:
        with self.lock:
            count = int(self.faults.get("drop_responses", 0))
            if count > 0:
                self.faults["drop_responses"] = count - 1
                return True
            return False

    def faults_payload(self) -> dict:
        with self.lock:
            return json.loads(json.dumps(self.faults))
