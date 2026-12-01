import unittest

from src.crdt.orset import ORSet


class ORSetTest(unittest.TestCase):
    """存在性：删除只撕自己看到的小票，并发新增的小票留下来（add-wins）。"""

    def test_add_wins_concurrent_add_and_remove(self):
        # A 先有 milk，然后撕掉自己看到的小票
        a = ORSet()
        a.add("milk", "A:1")
        a.remove("milk")
        # B 并发加 milk，新小票 A 没看到，撕不掉
        b = ORSet()
        b.add("milk", "B:1")

        merged = a.merged(b)
        self.assertTrue(merged.contains("milk"), "并发 add 应战胜 remove（add-wins）")
        self.assertEqual(merged.elements(), {"milk"})

    def test_remove_is_observed_only(self):
        a = ORSet()
        a.add("milk", "A:1")
        b = ORSet()
        b.add("milk", "B:1")
        # A 没看到 B:1，只撕得掉 A:1
        a.remove("milk")
        self.assertFalse(a.contains("milk"))
        self.assertTrue(b.contains("milk"))
        self.assertTrue(a.merged(b).contains("milk"))

    def test_merge_laws(self):
        a = ORSet({"A:1": "apple"}, set())
        b = ORSet({"B:1": "milk", "B:2": "apple"}, {"A:1"})
        c = ORSet({"C:1": "milk"}, {"B:1"})
        self.assertEqual(a.merged(b), b.merged(a))
        self.assertEqual(a.merged(b).merged(c), a.merged(b.merged(c)))
        self.assertEqual(a.merged(a), a)

    def test_duplicate_add_with_same_tag_is_idempotent(self):
        a = ORSet()
        a.add("apple", "A:1")
        before = a.copy()
        a.add("apple", "A:1")
        self.assertEqual(a, before)

    def test_same_tag_different_element_is_rejected(self):
        a = ORSet()
        a.add("apple", "A:1")
        with self.assertRaises(ValueError):
            a.add("milk", "A:1")


if __name__ == "__main__":
    unittest.main()
