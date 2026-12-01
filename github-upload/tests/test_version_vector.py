import unittest

from src.crdt.version_vector import VersionVector, merge_all


class VersionVectorTest(unittest.TestCase):
    """版本向量：合并逐项取最大，比较能分出先后、并发和相等。"""

    def test_merge_takes_componentwise_max(self):
        a = VersionVector({"A": 3, "B": 1})
        b = VersionVector({"A": 1, "B": 4, "C": 2})
        self.assertEqual(a.merged(b).to_dict(), {"A": 3, "B": 4, "C": 2})

    def test_merge_is_commutative_associative_idempotent(self):
        a = VersionVector({"A": 2, "B": 1})
        b = VersionVector({"A": 1, "C": 4})
        c = VersionVector({"B": 3, "C": 1})
        self.assertEqual(a.merged(b), b.merged(a))
        self.assertEqual(a.merged(b).merged(c), a.merged(b.merged(c)))
        self.assertEqual(a.merged(a), a)
        self.assertEqual(merge_all([a, b, c]), merge_all([c, a, b]))

    def test_compare(self):
        a = VersionVector({"A": 2, "B": 1})
        self.assertEqual(a.compare(VersionVector({"A": 2, "B": 1})), "equal")
        self.assertEqual(a.compare(VersionVector({"A": 3, "B": 1})), "before")
        self.assertEqual(a.compare(VersionVector({"A": 1, "B": 1})), "after")
        self.assertEqual(a.compare(VersionVector({"A": 3, "B": 0})), "concurrent")
        self.assertTrue(a.is_concurrent(VersionVector({"A": 3, "B": 0})))
        self.assertTrue(VersionVector({"A": 3, "B": 1}).dominates(a))

    def test_zero_components_are_ignored(self):
        self.assertEqual(VersionVector({"A": 0}), VersionVector({}))
        self.assertEqual(VersionVector({"A": 1}).to_dict(), {"A": 1})


if __name__ == "__main__":
    unittest.main()
