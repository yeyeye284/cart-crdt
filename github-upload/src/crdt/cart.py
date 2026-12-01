"""购物车状态：每件商品拆成"在不在"和"几件"两个字段，各按各的规则合并。

presence 用 OR-Set，qty 用 LWW（比 lamport / replica）。add 和 set_qty 都贴小票，
所以"还在改数量"的一端相当于重新声明还要这件商品，不会被并发删除误删。
想要"两端各 +1 就 +2"的累加语义，得换成 PN-Counter。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional

from .lww import LWWRegister, Timestamp
from .ops import ADD, REMOVE, SET_QTY, Op
from .orset import ORSet


@dataclass
class CartState:
    presence: ORSet = field(default_factory=ORSet)
    qty: Dict[str, LWWRegister] = field(default_factory=dict)

    # ---- 应用 op ----
    def apply_op(self, op: Op) -> None:
        if op.type == ADD:
            if op.qty is None:
                raise ValueError("add op 缺少数值 qty")
            self.presence.add(op.sku, op.op_id)
            self._set_qty(op.sku, int(op.qty), op.lamport, op.origin)
        elif op.type == SET_QTY:
            if op.qty is None:
                raise ValueError("set_qty op 缺少数值 qty")
            # 改数量也贴一张小票：等于声明"我还要这件"，并发删除撕不到它。
            self.presence.add(op.sku, op.op_id)
            self._set_qty(op.sku, int(op.qty), op.lamport, op.origin)
        elif op.type == REMOVE:
            self.presence.remove_tags(op.tags)
        else:
            raise ValueError(f"未知 op 类型：{op.type!r}")

    def _set_qty(self, sku: str, qty: int, lamport: int, origin: str) -> None:
        register = self.qty.setdefault(sku, LWWRegister())
        register.assign(qty, Timestamp(lamport, origin))

    # ---- 查询 ----
    def is_present(self, sku: str) -> bool:
        return self.presence.contains(sku)

    def observed_tags(self, sku: str) -> List[str]:
        return self.presence.live_tags(sku)

    def qty_of(self, sku: str) -> int:
        register = self.qty.get(sku)
        return int(register.value) if register and register.value is not None else 1

    def visible_items(self) -> List[dict]:
        items = []
        for sku in sorted(self.presence.elements()):
            register = self.qty.get(sku)
            items.append(
                {
                    "sku": sku,
                    "qty": self.qty_of(sku),
                    "tags": len(self.presence.live_tags(sku)),
                    "qty_ts": register.ts.to_dict() if register and register.ts else None,
                }
            )
        return items

    # ---- 合并状态 ----
    def merged(self, other: "CartState") -> "CartState":
        qty: Dict[str, LWWRegister] = {}
        for sku in set(self.qty) | set(other.qty):
            left = self.qty.get(sku, LWWRegister())
            right = other.qty.get(sku, LWWRegister())
            qty[sku] = left.merged(right)
        return CartState(presence=self.presence.merged(other.presence), qty=qty)

    def copy(self) -> "CartState":
        return CartState(
            presence=self.presence.copy(),
            qty={sku: LWWRegister(reg.value, reg.ts) for sku, reg in self.qty.items()},
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, CartState):
            return NotImplemented
        return self.presence == other.presence and self.qty == other.qty

    # ---- 序列化 ----
    def to_dict(self, debug: bool = False) -> dict:
        payload = {
            "items": self.visible_items(),
            "tombstones": len(self.presence.removed),
        }
        if debug:
            payload["presence"] = self.presence.to_dict()
            payload["qty"] = {sku: reg.to_dict() for sku, reg in sorted(self.qty.items())}
        return payload

    @classmethod
    def from_dict(cls, data: dict) -> "CartState":
        return cls(
            presence=ORSet.from_dict(data.get("presence") or {}),
            qty={
                sku: LWWRegister.from_dict(reg)
                for sku, reg in (data.get("qty") or {}).items()
            },
        )
