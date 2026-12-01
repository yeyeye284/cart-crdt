"""LWW 寄存器：商品数量听"最新一票"的。

比较键是 (lamport, replica)：lamport 大的赢，打平按副本名定胜负；
墙上时间只给界面看，不参与合并。
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional


@dataclass(frozen=True, order=True)
class Timestamp:
    lamport: int
    replica: str

    def to_dict(self) -> dict:
        return {"lamport": self.lamport, "replica": self.replica}

    @classmethod
    def from_dict(cls, data: dict) -> "Timestamp":
        return cls(int(data["lamport"]), str(data["replica"]))


@dataclass
class LWWRegister:
    value: Any = None
    ts: Optional[Timestamp] = None

    def assign(self, value: Any, ts: Timestamp) -> "LWWRegister":
        if self.ts is None or ts > self.ts:
            self.value = value
            self.ts = ts
        return self

    def merged(self, other: "LWWRegister") -> "LWWRegister":
        result = LWWRegister(self.value, self.ts)
        if other is None or other.ts is None:
            return result
        if result.ts is None:
            return LWWRegister(other.value, other.ts)
        if other.ts > result.ts:
            return LWWRegister(other.value, other.ts)
        if other.ts < result.ts:
            return result
        # 时间戳打平：按值定个固定赢家，保证各副本结果一致。
        if other.value == result.value:
            return result
        winner = max((result, other), key=lambda r: repr(r.value))
        return LWWRegister(winner.value, winner.ts)

    def to_dict(self) -> dict:
        return {
            "value": self.value,
            "ts": self.ts.to_dict() if self.ts else None,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "LWWRegister":
        ts = data.get("ts")
        return cls(data.get("value"), Timestamp.from_dict(ts) if ts else None)
