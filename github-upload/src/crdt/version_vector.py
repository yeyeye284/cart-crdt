"""版本向量：一张"每个作者我看到了第几条"的账。

本地写只给自己 +1，同步时逐项取最大；compare() 判断两次改动是有先后还是并发。
"""
from __future__ import annotations

from typing import Dict, Iterable, Mapping, Optional


class VersionVector:
    __slots__ = ("counters",)

    def __init__(self, counters: Optional[Mapping[str, int]] = None):
        raw = counters or {}
        self.counters: Dict[str, int] = {
            str(k): int(v) for k, v in raw.items() if int(v) > 0
        }

    # ---- 基础操作 ----
    def copy(self) -> "VersionVector":
        return VersionVector(self.counters)

    def get(self, replica: str) -> int:
        return self.counters.get(replica, 0)

    def increment(self, replica: str, delta: int = 1) -> "VersionVector":
        self.counters[replica] = self.get(replica) + delta
        return self

    def observe(self, replica: str, seq: int) -> "VersionVector":
        """记下：已看到该作者的第 seq 条。"""
        if seq > self.get(replica):
            self.counters[replica] = int(seq)
        return self

    def merged(self, other: "VersionVector") -> "VersionVector":
        result = self.copy()
        result.merge_in_place(other)
        return result

    def merge_in_place(self, other: "VersionVector") -> "VersionVector":
        for replica, seq in other.counters.items():
            if seq > self.get(replica):
                self.counters[replica] = seq
        return self

    # ---- 因果比较 ----
    def compare(self, other: "VersionVector") -> str:
        keys = set(self.counters) | set(other.counters)
        le = all(self.get(k) <= other.get(k) for k in keys)
        ge = all(self.get(k) >= other.get(k) for k in keys)
        if le and ge:
            return "equal"
        if le:
            return "before"
        if ge:
            return "after"
        return "concurrent"

    def dominates(self, other: "VersionVector") -> bool:
        """self 是否已经因果覆盖 other。"""
        return self.compare(other) in ("after", "equal")

    def is_concurrent(self, other: "VersionVector") -> bool:
        return self.compare(other) == "concurrent"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, VersionVector):
            return NotImplemented
        return self.compare(other) == "equal"

    def __le__(self, other: "VersionVector") -> bool:
        return self.compare(other) in ("before", "equal")

    def __ge__(self, other: "VersionVector") -> bool:
        return self.compare(other) in ("after", "equal")

    def __repr__(self) -> str:
        inner = ", ".join(f"{k}:{v}" for k, v in sorted(self.counters.items()))
        return f"VV({inner})"

    def to_dict(self) -> Dict[str, int]:
        return dict(sorted(self.counters.items()))

    @classmethod
    def from_dict(cls, data: Optional[Mapping[str, int]]) -> "VersionVector":
        return cls(data or {})


def merge_all(vectors: Iterable[VersionVector]) -> VersionVector:
    result = VersionVector()
    for vv in vectors:
        result.merge_in_place(vv)
    return result
