import unittest

from src.crdt.lww import LWWRegister, Timestamp


class LWWTest(unittest.TestCase):
    """数量只认 (lamport, replica)，跟到达顺序和物理时钟无关。"""

    def test_higher_lamport_wins_regardless_of_order(self):
        older = LWWRegister("old", Timestamp(1, "A"))
        newer = LWWRegister("new", Timestamp(2, "B"))
        self.assertEqual(older.merged(newer).value, "new")
        self.assertEqual(newer.merged(older).value, "new")

    def test_tie_is_broken_by_replica_id(self):
        left = LWWRegister(5, Timestamp(2, "A"))
        right = LWWRegister(9, Timestamp(2, "B"))
        self.assertEqual(left.merged(right).value, 9)
        self.assertEqual(right.merged(left).value, 9)

    def test_physical_clock_is_not_part_of_timestamp(self):
        # 时间戳里没有物理时钟字段，想用也用不上。
        ts = Timestamp(7, "A")
        self.assertEqual(ts.to_dict(), {"lamport": 7, "replica": "A"})

    def test_merge_laws(self):
        a = LWWRegister(1, Timestamp(1, "A"))
        b = LWWRegister(2, Timestamp(2, "B"))
        c = LWWRegister(3, Timestamp(2, "C"))
        self.assertEqual(a.merged(b), b.merged(a))
        self.assertEqual(a.merged(b).merged(c), a.merged(b.merged(c)))
        self.assertEqual(a.merged(a), a)


if __name__ == "__main__":
    unittest.main()
