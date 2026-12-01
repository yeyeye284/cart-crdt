"""PN-Counter：可选的数量"累加"方案，服务端默认没启用。

每个副本只改自己的格子，合并逐格取最大，并发 +1 才不会互相覆盖；
代价是不能直接"设为 5"，删除后重新加购还要额外处理旧计数。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict


@dataclass
class PNCounter:
    positive: Dict[str, int] = field(default_factory=dict)
    negative: Dict[str, int] = field(default_factory=dict)

    def add(self, replica: str, amount: int = 1) -> None:
        if amount < 0:
            self.sub(replica, -amount)
        else:
            self.positive[replica] = self.positive.get(replica, 0) + amount

    def sub(self, replica: str, amount: int = 1) -> None:
        if amount < 0:
            self.add(replica, -amount)
        else:
            self.negative[replica] = self.negative.get(replica, 0) + amount

    def value(self) -> int:
        return sum(self.positive.values()) - sum(self.negative.values())

    def merged(self, other: "PNCounter") -> "PNCounter":
        positive = dict(self.positive)
        negative = dict(self.negative)
        for replica, count in other.positive.items():
            positive[replica] = max(positive.get(replica, 0), count)
        for replica, count in other.negative.items():
            negative[replica] = max(negative.get(replica, 0), count)
        return PNCounter(positive=positive, negative=negative)

    def copy(self) -> "PNCounter":
        return PNCounter(dict(self.positive), dict(self.negative))
