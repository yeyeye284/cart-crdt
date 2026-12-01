"""故障实验：改数量与并发删除同时发生，改数量的一端相当于重新声明还要商品。

运行：python -m scripts.qty_vs_remove
"""
from __future__ import annotations

import argparse
import sys
import time

from .cluster import Cluster


def find_milk(items: list) -> dict | None:
    return next((item for item in items if item["sku"] == "milk"), None)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="改数量与并发删除实验")
    parser.add_argument("--base-port", type=int, default=7180)
    args = parser.parse_args(argv)

    print("预测：A 删除 milk 与 B 改数量并发，B 的新标签撕不掉，恢复后三副本均为 milk ×5。")
    with Cluster(
        base_port=args.base_port, keep_data=False, sync_interval=0.2
    ) as cluster:
        cluster.post("A", "/cart/items", {"sku": "milk", "qty": 1})
        time.sleep(0.8)
        baseline = find_milk(cluster.cart("B")["items"])
        if not baseline:
            print("FAIL：基线未同步到 B")
            return 1
        print(f"基线：A 与 B 都看到 milk，标签数 {baseline['tags']}。")

        cluster.post("A", "/admin/fault", {"isolated": True})
        cluster.post("B", "/admin/fault", {"isolated": True})
        print("注入：A 与 B 双向隔离，A 删除 milk，B 将 milk 数量改为 5。")
        cluster.delete("A", "/cart/items/milk", {})
        cluster.patch("B", "/cart/items/milk", {"qty": 5})
        print(f"  分区中 A：{cluster.cart('A')['items']}")
        print(f"  分区中 B：{cluster.cart('B')['items']}")

        cluster.post("A", "/admin/fault", {"isolated": False})
        cluster.post("B", "/admin/fault", {"isolated": False})
        time.sleep(1.5)

        results = {}
        for rid in ("A", "B", "C"):
            item = find_milk(cluster.cart(rid)["items"])
            results[rid] = item
            print(f"  恢复后 {rid}：{item}")
        print("解释：改数量也贴新标签，删除只撕自己看到的旧标签，所以商品保留；数量按 LWW 决胜。")

        passed = all(
            item is not None and item["qty"] == 5 and item["tags"] >= 1
            for item in results.values()
        )
        print("PASS：三副本均为 milk ×5" if passed else "FAIL：三副本结果不一致")
        return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
