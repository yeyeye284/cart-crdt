"""OR-Set：用"小票"决定商品在不在。

每次 add 或 set_qty 贴一张唯一小票（op_id），remove 只撕自己看到的小票；
别人并发新贴的小票撕不掉，所以"重新加购"和"还在改数量"都保得住商品。
合并就是两个集合取并集。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Set


@dataclass
class ORSet:
    adds: Dict[str, str] = field(default_factory=dict)
    removed: Set[str] = field(default_factory=set)

    def add(self, element: str, tag: str) -> None:
        existing = self.adds.get(tag)
        if existing is not None and existing != element:
            raise ValueError(f"tag {tag!r} 已绑定到 {existing!r}，不能再绑定 {element!r}")
        self.adds[tag] = element

    def live_tags(self, element: str) -> List[str]:
        return sorted(
            tag
            for tag, value in self.adds.items()
            if value == element and tag not in self.removed
        )

    def all_tags(self, element: str) -> List[str]:
        return sorted(tag for tag, value in self.adds.items() if value == element)

    def remove_tags(self, tags: Iterable[str]) -> None:
        self.removed.update(tags)

    def remove(self, element: str) -> List[str]:
        """只撕自己当前看得到的小票，返回撕掉的列表。"""
        tags = self.live_tags(element)
        self.remove_tags(tags)
        return tags

    def contains(self, element: str) -> bool:
        return any(
            value == element and tag not in self.removed
            for tag, value in self.adds.items()
        )

    def elements(self) -> Set[str]:
        return {
            value
            for tag, value in self.adds.items()
            if tag not in self.removed
        }

    def merged(self, other: "ORSet") -> "ORSet":
        adds = dict(self.adds)
        for tag, element in other.adds.items():
            existing = adds.get(tag)
            if existing is not None and existing != element:
                raise ValueError(f"tag 冲突：{tag!r} 同时指向 {existing!r} 和 {element!r}")
            adds[tag] = element
        return ORSet(adds=adds, removed=set(self.removed) | set(other.removed))

    def copy(self) -> "ORSet":
        return ORSet(adds=dict(self.adds), removed=set(self.removed))

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, ORSet):
            return NotImplemented
        return self.adds == other.adds and self.removed == other.removed

    def to_dict(self) -> dict:
        return {"adds": dict(self.adds), "removed": sorted(self.removed)}

    @classmethod
    def from_dict(cls, data: dict) -> "ORSet":
        return cls(
            adds={str(k): str(v) for k, v in (data.get("adds") or {}).items()},
            removed=set(data.get("removed") or []),
        )
