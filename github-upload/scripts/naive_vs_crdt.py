"""对比实验：整份覆盖保存 vs CRDT 合并，看谁会在并发加购时丢商品。

运行：python -m scripts.naive_vs_crdt
"""
from __future__ import annotations

import sys

try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass

from src.crdt.cart import CartState
from src.crdt.ops import ADD, REMOVE, Op


def make_op(op_id, origin, seq, lamport, op_type, sku, qty=None, tags=(), vv=None):
    return Op(
        op_id=op_id,
        origin=origin,
        seq=seq,
        lamport=lamport,
        vv=vv or {origin: seq},
        type=op_type,
        sku=sku,
        qty=qty,
        tags=tuple(tags),
    )


def naive_whole_cart() -> tuple:
    """两个客户端各自保存整份购物车，后保存的覆盖先保存的。"""
    initial = {"milk": 1}
    phone = dict(initial)
    phone["apple"] = 2          # 手机加购 apple
    pc = dict(initial)
    pc["coffee"] = 1            # 电脑加购 coffee
    phone_saved = dict(phone)   # 手机先保存
    pc_saved = dict(pc)         # 电脑后保存（整份覆盖）
    final = pc_saved
    lost = set(phone_saved) - set(final)
    return initial, phone_saved, pc_saved, final, lost


def crdt_parallel_adds() -> CartState:
    state_a = CartState()
    state_b = CartState()
    state_a.apply_op(make_op("A:1", "A", 1, 1, ADD, "apple", 2))
    state_b.apply_op(make_op("B:1", "B", 1, 1, ADD, "coffee", 1))
    return state_a.merged(state_b)


def crdt_add_wins() -> CartState:
    state_a = CartState()
    state_a.apply_op(make_op("A:1", "A", 1, 1, ADD, "milk", 1))
    state_b = state_a.copy()
    removal_tags = state_a.observed_tags("milk")
    state_a.apply_op(
        make_op("A:2", "A", 2, 2, REMOVE, "milk", tags=removal_tags)
    )
    state_b.apply_op(make_op("B:1", "B", 1, 2, ADD, "milk", 3))
    return state_a.merged(state_b)


def main() -> int:
    initial, phone, pc, final, lost = naive_whole_cart()
    print("=" * 72)
    print("A. 朴素方案：整份购物车覆盖保存")
    print("=" * 72)
    print(f"  初始购物车           : {initial}")
    print(f"  手机读取后加 apple   : {phone}  -> 保存")
    print(f"  电脑读取后加 coffee  : {pc}  -> 稍后保存（整份覆盖）")
    print(f"  最终服务端购物车     : {final}")
    print(f"  被覆盖丢失的商品     : {sorted(lost)}")
    print("  结论：覆盖式保存把手机端的 apple 直接抹掉，分区越久越容易丢。")

    merged = crdt_parallel_adds()
    print()
    print("=" * 72)
    print("B. CRDT：不同 SKU 的并发 add 取并集")
    print("=" * 72)
    print(f"  手机副本 A 状态      : apple×2")
    print(f"  电脑副本 B 状态      : coffee×1")
    print(f"  merge(A, B)          : {[(i['sku'], i['qty']) for i in merged.visible_items()]}")
    print("  结论：A/B 的商品都保留，没有任何一端被覆盖。")

    add_wins = crdt_add_wins()
    print()
    print("=" * 72)
    print("C. CRDT：手机删除 milk 与电脑并发加购 milk")
    print("=" * 72)
    print("  手机 A：先同步到 milk(A:1)，随后删除自己观测到的 tag A:1")
    print("  电脑 B：并发 add milk(B:1)，新 tag 未被 A 的 remove 观测")
    print(f"  merge(A, B)          : {[(i['sku'], i['qty'], i['tags']) for i in add_wins.visible_items()]}")
    print("  结论：OR-Set add-wins，milk 仍然存在，数量由并发 add 的 LWW 值决定。")

    print()
    print("=" * 72)
    print("对照结论")
    print("=" * 72)
    print("  朴素覆盖：并发编辑会丢商品，结果依赖最后一次整体保存的顺序。")
    print("  CRDT    ：不同 SKU 并集、同 SKU 的删除/新增 add-wins、数量 LWW，")
    print("            合并满足交换/结合/幂等，因此分区恢复后不会丢单。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
