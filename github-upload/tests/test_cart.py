import random
import unittest

from src.crdt.cart import CartState
from src.crdt.lww import Timestamp
from src.crdt.ops import ADD, REMOVE, SET_QTY, Op
from src.crdt.pn_counter import PNCounter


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
        wall_time="2026-11-26T00:00:00Z",
    )


class CartStateTest(unittest.TestCase):
    """购物车合并：不同商品并存、数量 LWW、并发删除与改数量、乱序重复都收敛。"""

    def test_concurrent_adds_of_different_skus_both_survive(self):
        a = CartState()
        a.apply_op(make_op("A:1", "A", 1, 1, ADD, "apple", 2))
        b = CartState()
        b.apply_op(make_op("B:1", "B", 1, 1, ADD, "milk", 1))

        merged = a.merged(b)
        self.assertEqual({item["sku"] for item in merged.visible_items()}, {"apple", "milk"})
        self.assertEqual(merged.qty_of("apple"), 2)
        self.assertEqual(merged.qty_of("milk"), 1)

    def test_concurrent_qty_edits_converge_to_same_lww_winner(self):
        a = CartState()
        a.apply_op(make_op("A:1", "A", 1, 1, ADD, "apple", 1))
        b = a.copy()
        a.apply_op(make_op("A:2", "A", 2, 2, SET_QTY, "apple", 5))
        b.apply_op(make_op("B:1", "B", 1, 2, SET_QTY, "apple", 9))

        left = a.merged(b)
        right = b.merged(a)
        self.assertEqual(left.visible_items(), right.visible_items())
        # (lamport=2, replica="B") > (lamport=2, replica="A")
        self.assertEqual(left.qty_of("apple"), 9)

    def test_remove_vs_concurrent_add_is_add_wins(self):
        a = CartState()
        a.apply_op(make_op("A:1", "A", 1, 1, ADD, "milk", 1))
        b = a.copy()

        # A 只撕自己看到的小票
        removal = make_op("A:2", "A", 2, 2, REMOVE, "milk", tags=a.observed_tags("milk"))
        a.apply_op(removal)
        # B 并发加购 milk，新小票 B:1 不在 A 看到的范围里
        b.apply_op(make_op("B:1", "B", 1, 2, ADD, "milk", 3))

        merged = a.merged(b)
        self.assertTrue(merged.is_present("milk"))
        self.assertEqual(merged.qty_of("milk"), 3, "并发 add 的 qty 应参与 LWW")

    def test_set_qty_vs_concurrent_remove_keeps_item(self):
        # 改数量也贴小票：A 撕掉看到的 A:1，B 的新小票 B:1 撕不到
        a = CartState()
        a.apply_op(make_op("A:1", "A", 1, 1, ADD, "milk", 1))
        b = a.copy()
        a.apply_op(make_op("A:2", "A", 2, 2, REMOVE, "milk", tags=a.observed_tags("milk")))
        b.apply_op(make_op("B:1", "B", 1, 2, SET_QTY, "milk", 5))

        merged = a.merged(b)
        self.assertTrue(merged.is_present("milk"))
        self.assertEqual(merged.qty_of("milk"), 5)
        self.assertEqual(merged.observed_tags("milk"), ["B:1"])

    def test_merge_laws_and_idempotence(self):
        a = CartState()
        a.apply_op(make_op("A:1", "A", 1, 1, ADD, "apple", 1))
        b = a.copy()
        b.apply_op(make_op("B:1", "B", 1, 2, ADD, "milk", 2))
        c = a.copy()
        c.apply_op(make_op("A:2", "A", 2, 3, SET_QTY, "apple", 6))

        self.assertEqual(a.merged(b), b.merged(a))
        self.assertEqual(a.merged(b).merged(c), a.merged(b.merged(c)))
        self.assertEqual(a.merged(a), a)

    def test_random_permutations_converge(self):
        ops = [
            make_op("A:1", "A", 1, 1, ADD, "apple", 1),
            make_op("B:1", "B", 1, 1, ADD, "milk", 2),
            make_op("A:2", "A", 2, 2, SET_QTY, "apple", 4),
            make_op("B:2", "B", 2, 2, SET_QTY, "milk", 5),
            make_op("A:3", "A", 3, 3, ADD, "bread", 1),
            make_op("B:3", "B", 3, 3, REMOVE, "bread", tags=("A:3",)),
            make_op("A:4", "A", 4, 4, ADD, "milk", 7),
        ]
        expected = CartState()
        for op in ops:
            expected.apply_op(op)

        rng = random.Random(20261126)
        for _ in range(30):
            shuffled = ops[:]
            rng.shuffle(shuffled)
            state = CartState()
            for op in shuffled:
                state.apply_op(op)
            self.assertEqual(state, expected)

    def test_duplicate_ops_are_idempotent(self):
        op = make_op("A:1", "A", 1, 1, ADD, "apple", 2)
        once = CartState()
        once.apply_op(op)
        three_times = CartState()
        for _ in range(3):
            three_times.apply_op(op)
        self.assertEqual(once, three_times)
        self.assertEqual(len(once.observed_tags("apple")), 1)

    def test_debug_serialization_roundtrip(self):
        state = CartState()
        state.apply_op(make_op("A:1", "A", 1, 1, ADD, "apple", 2))
        restored = CartState.from_dict(state.to_dict(debug=True))
        self.assertEqual(state, restored)


class PNCounterTest(unittest.TestCase):
    """可选的数量累加方案：并发 +1 不丢，逐副本分量取最大。"""

    def test_concurrent_increments_do_not_lose_updates(self):
        a = PNCounter()
        b = PNCounter()
        a.add("A", 1)
        b.add("B", 2)
        self.assertEqual(a.merged(b).value(), 3)
        self.assertEqual(b.merged(a).value(), 3)

    def test_decrement(self):
        counter = PNCounter()
        counter.add("A", 5)
        counter.sub("A", 2)
        self.assertEqual(counter.value(), 3)


if __name__ == "__main__":
    unittest.main()
