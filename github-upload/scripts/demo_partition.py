"""一键演示：隔离 A/B 后两端并发写，恢复后两边新增都在。

运行：python -m scripts.demo_partition（自动起三个副本，无需 Docker）
"""
from __future__ import annotations

import sys
import time

try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass

from .cluster import Cluster


def line(title: str = "") -> None:
    print("\n" + "=" * 74)
    if title:
        print(title)
        print("=" * 74)


def show(cluster: Cluster, title: str) -> None:
    line(title)
    cluster.print_status(["A", "B", "C"])


def items_map(cluster: Cluster, rid: str) -> dict:
    return cluster.items_of(rid)


def main() -> int:
    cluster = Cluster(replicas=("A", "B", "C"), sync_interval=0.25, keep_data=False)
    try:
        line("启动三副本（A=手机，B=电脑，C=观察者）")
        cluster.start()
        print(f"  集群地址：{cluster.urls}")
        print(f"  数据目录：{cluster.data_root}")

        # 1. 建立共同基线
        cluster.add("A", "apple", 2)
        cluster.add("B", "milk", 1)
        cluster.wait_converged(timeout=8)
        show(cluster, "1. 基线：两端都看到 apple×2、milk×1")

        # 2. A/B 都隔离，避免 C 在中间当桥
        cluster.fault("A", {"isolated": True})
        cluster.fault("B", {"isolated": True})
        time.sleep(0.5)
        print("\n2. 已隔离 A 与 B（双向分区）；C 仍保留旧状态。")

        # 3. 分区期间并发写：各自都能写成功
        cluster.add("A", "bread", 1)
        cluster.add("B", "coffee", 2)
        cluster.remove("A", "milk")            # 手机删除 milk（观测删除）
        cluster.add("B", "milk", 3)            # 电脑并发重新加购 milk（新 tag）
        time.sleep(0.6)

        show(cluster, "3. 分区期间：三端视图不同，但 A/B 的写入都成功")
        assert "bread" in items_map(cluster, "A"), "A 应该能写入 bread"
        assert "coffee" not in items_map(cluster, "A"), "分区时 A 不应看到 B 的 coffee"
        assert "coffee" in items_map(cluster, "B"), "B 应该能写入 coffee"
        assert "bread" not in items_map(cluster, "B"), "分区时 B 不应看到 A 的 bread"
        assert "milk" not in items_map(cluster, "A"), "A 已删除自己观测到的 milk"
        print("  ✓ 分区可写：A 与 B 各自成功，且互相看不到对方的新写入")

        # 4. 恢复网络
        cluster.reset_faults("A")
        cluster.reset_faults("B")
        print("\n4. 恢复双向同步，等待 anti-entropy 收敛…")
        cluster.wait_converged(timeout=12)
        show(cluster, "5. 收敛后：两端看到完全相同的购物车")

        final = items_map(cluster, "A")
        expected = {"apple": 2, "bread": 1, "coffee": 2, "milk": 3}
        for sku, qty in expected.items():
            assert sku in final, f"丢失商品：{sku}"
            assert final[sku]["qty"] == qty, f"{sku} 数量错误：{final[sku]['qty']} != {qty}"
        assert set(final) == set(expected), f"商品集合不一致：{set(final)}"

        conflicts = cluster.debug("B").get("conflicts") or []
        line("6. 冲突解释")
        print(f"  B 副本检测到的并发冲突数：{len(conflicts)}")
        for conflict in conflicts[:4]:
            print(f"  - {conflict['sku']}: {conflict['resolution']}")
            print(
                f"    incoming={conflict['incoming']['op_id']} "
                f"prior={((conflict.get('prior') or {}).get('op_id'))} "
                f"qty_after={conflict.get('qty_after')}"
            )
        print(
            "\n  关键点：milk 的旧标签被手机删除，但电脑并发 add 产生了新标签，"
            "\n  OR-Set 的 add-wins 让新加购存活；apple/bread/coffee 是不同 SKU，直接取并集。"
        )

        line("PASS：分区期间可写，恢复后不丢任何一端新增商品")
        return 0
    finally:
        cluster.cleanup()


if __name__ == "__main__":
    sys.exit(main())
