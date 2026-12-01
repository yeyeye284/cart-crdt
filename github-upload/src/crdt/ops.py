"""一条改动记录（op）：既是 WAL 的一行，也是副本间同步的一条消息。

op_id = origin:seq 是它的身份证，同步时靠它去重；seq 存进 meta.json，WAL 被删也不复用旧号。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Optional, Sequence, Tuple

ADD = "add"
SET_QTY = "set_qty"
REMOVE = "remove"


@dataclass(frozen=True)
class Op:
    op_id: str
    origin: str
    seq: int
    lamport: int
    vv: Dict[str, int]
    type: str
    sku: str
    qty: Optional[int] = None
    tags: Tuple[str, ...] = ()
    client_op_id: Optional[str] = None
    wall_time: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "op_id": self.op_id,
            "origin": self.origin,
            "seq": self.seq,
            "lamport": self.lamport,
            "vv": dict(self.vv),
            "type": self.type,
            "sku": self.sku,
            "qty": self.qty,
            "tags": list(self.tags),
            "client_op_id": self.client_op_id,
            "wall_time": self.wall_time,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "Op":
        return cls(
            op_id=str(data["op_id"]),
            origin=str(data["origin"]),
            seq=int(data["seq"]),
            lamport=int(data["lamport"]),
            vv={str(k): int(v) for k, v in (data.get("vv") or {}).items()},
            type=str(data["type"]),
            sku=str(data["sku"]),
            qty=int(data["qty"]) if data.get("qty") is not None else None,
            tags=tuple(data.get("tags") or ()),
            client_op_id=data.get("client_op_id"),
            wall_time=data.get("wall_time"),
        )


def make_op_id(origin: str, seq: int) -> str:
    return f"{origin}:{seq}"


def sort_ops(ops: Sequence[Op]) -> list:
    """只为输出好看，排序结果不代表因果先后。"""
    return sorted(ops, key=lambda op: (op.origin, op.seq))
