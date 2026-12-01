"""前台启动本地三副本集群，浏览器打开 http://127.0.0.1:7101；Ctrl+C 退出。

运行：python -m scripts.run_cluster
"""
from __future__ import annotations

import argparse
import sys
import time

from .cluster import Cluster


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="启动本地三副本集群")
    parser.add_argument("--base-port", type=int, default=7100)
    parser.add_argument("--data-root", default="runtime/manual")
    parser.add_argument("--sync-interval", type=float, default=0.3)
    args = parser.parse_args(argv)

    cluster = Cluster(
        base_port=args.base_port,
        data_root=args.data_root,
        replicas=("A", "B", "C"),
        sync_interval=args.sync_interval,
        keep_data=True,
    )
    try:
        cluster.start()
        print("CartCRDT 三副本已启动：")
        for rid, url in cluster.urls.items():
            print(f"  副本 {rid}: {url}")
        print(f"  Web UI : {cluster.urls['A']}/")
        print(f"  数据目录: {cluster.data_root}")
        print("按 Ctrl+C 停止。\n")
        while True:
            time.sleep(1.0)
    except KeyboardInterrupt:
        print("\n正在停止副本…")
    finally:
        cluster.stop_all()
    return 0


if __name__ == "__main__":
    sys.exit(main())
