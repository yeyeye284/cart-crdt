"""启动一个副本服务。

例：python -m src.server --replica A --port 7101 --peer B=http://127.0.0.1:7102 --data-dir data/A
"""
from __future__ import annotations

import argparse
import json
import signal
import sys
from pathlib import Path

from .api import ReplicaHTTPServer
from .replica import Replica


def parse_peers(values) -> dict:
    peers = {}
    for item in values or []:
        if "=" not in item:
            raise argparse.ArgumentTypeError(
                f"peer 需要形如 B=http://127.0.0.1:7102，收到：{item}"
            )
        name, url = item.split("=", 1)
        name = name.strip()
        url = url.strip()
        if not name or not url.startswith("http"):
            raise argparse.ArgumentTypeError(f"非法 peer：{item}")
        peers[name] = url
    return peers


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="CartCRDT 副本服务")
    parser.add_argument("--replica", required=True, help="副本 ID，例如 A/B/C")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument(
        "--peer",
        action="append",
        default=[],
        help="对端副本，格式 ID=http://host:port，可重复",
    )
    parser.add_argument("--data-dir", default=None, help="WAL 目录，默认 data/<replica>")
    parser.add_argument("--sync-interval", type=float, default=0.4)
    parser.add_argument("--pull-limit", type=int, default=200)
    parser.add_argument("--no-sync", action="store_true", help="只读本地，不启动同步线程")
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    data_dir = Path(args.data_dir or f"data/{args.replica}")
    replica = Replica(
        replica_id=args.replica,
        data_dir=data_dir,
        peers=parse_peers(args.peer),
        sync_interval=args.sync_interval,
        pull_limit=args.pull_limit,
        sync_enabled=not args.no_sync,
    )
    replica.start()

    server = ReplicaHTTPServer((args.host, args.port), replica)

    def shutdown(signum, frame):  # noqa: ARG001
        replica.stop()
        server.shutdown()

    try:
        signal.signal(signal.SIGTERM, shutdown)
    except (ValueError, AttributeError):
        pass

    print(
        json.dumps(
            {
                "event": "replica_started",
                "replica": args.replica,
                "url": f"http://{args.host}:{args.port}",
                "data_dir": str(data_dir),
                "peers": replica.peers,
                "pid": None,
            },
            ensure_ascii=False,
        ),
        flush=True,
    )
    try:
        server.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        replica.stop()
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
