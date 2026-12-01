"""命令行客户端：模拟手机/电脑连到某个副本。

例：python -m scripts.cart --server http://127.0.0.1:7101 add apple --qty 2
"""
from __future__ import annotations

import argparse
import json
import sys
from urllib.parse import quote

try:
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
except Exception:
    pass

from .cluster import http_json


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="CartCRDT 命令行客户端")
    parser.add_argument("--server", default="http://127.0.0.1:7101", help="副本地址")
    parser.add_argument("--json", action="store_true", help="输出原始 JSON")
    sub = parser.add_subparsers(dest="command", required=True)

    add = sub.add_parser("add", help="加入商品")
    add.add_argument("sku")
    add.add_argument("--qty", type=int, default=1)
    add.add_argument("--op-id", default=None)

    set_qty = sub.add_parser("set", help="设置数量（LWW）")
    set_qty.add_argument("sku")
    set_qty.add_argument("qty", type=int)
    set_qty.add_argument("--op-id", default=None)

    remove = sub.add_parser("rm", help="删除商品（观测删除）")
    remove.add_argument("sku")
    remove.add_argument("--op-id", default=None)

    sub.add_parser("list", help="查看购物车")
    sub.add_parser("debug", help="查看内部状态")
    sub.add_parser("conflicts", help="查看并发冲突")
    sub.add_parser("sync", help="立即触发一次 anti-entropy")
    sub.add_parser("ops", help="查看 op log")

    fault = sub.add_parser("fault", help="设置故障")
    fault.add_argument("--json", dest="fault_json", default="{}")
    fault.add_argument("--isolated", action="store_true")
    fault.add_argument("--partition", default=None, help="逗号分隔的副本，如 B,C")
    fault.add_argument("--delay-ms", type=int, default=None)
    fault.add_argument("--duplicate", type=int, default=None)
    fault.add_argument("--drop", type=int, default=None)
    fault.add_argument("--clock", type=int, default=None)
    return parser


def print_cart(payload: dict) -> None:
    print(f"副本 {payload.get('replica')}  VV={payload.get('vv')}  lamport={payload.get('lamport')}")
    items = payload.get("items") or []
    if not items:
        print("  (购物车为空)")
        return
    for item in items:
        print(f"  - {item['sku']:<12} x{item['qty']:<4} tags={item.get('tags')}")


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    base = args.server.rstrip("/")
    try:
        if args.command == "add":
            payload = {"sku": args.sku, "qty": args.qty}
            if args.op_id:
                payload["opId"] = args.op_id
            _, result = http_json(base + "/cart/items", "POST", payload)
        elif args.command == "set":
            payload = {"qty": args.qty}
            if args.op_id:
                payload["opId"] = args.op_id
            _, result = http_json(
                base + "/cart/items/" + quote(args.sku, safe=""), "PATCH", payload
            )
        elif args.command == "rm":
            payload = {}
            if args.op_id:
                payload["opId"] = args.op_id
            _, result = http_json(
                base + "/cart/items/" + quote(args.sku, safe=""), "DELETE", payload
            )
        elif args.command == "list":
            _, result = http_json(base + "/cart")
        elif args.command == "debug":
            _, result = http_json(base + "/debug/state")
        elif args.command == "conflicts":
            _, result = http_json(base + "/conflicts")
        elif args.command == "ops":
            _, result = http_json(base + "/ops")
        elif args.command == "sync":
            _, result = http_json(base + "/admin/sync", "POST", {})
        elif args.command == "fault":
            payload = json.loads(args.fault_json or "{}")
            if args.isolated:
                payload["isolated"] = True
            if args.partition is not None:
                payload["partition_peers"] = [
                    part.strip() for part in args.partition.split(",") if part.strip()
                ]
            for key, value in (
                ("sync_delay_ms", args.delay_ms),
                ("duplicate_factor", args.duplicate),
                ("drop_responses", args.drop),
                ("clock_offset_sec", args.clock),
            ):
                if value is not None:
                    payload[key] = value
            _, result = http_json(base + "/admin/fault", "POST", payload)
        else:
            raise RuntimeError("未知命令")
    except Exception as exc:
        print(f"错误：{exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    elif args.command == "list":
        print_cart(result)
    elif args.command in ("add", "set", "rm"):
        print(
            f"{'幂等重试' if result.get('duplicate') else '写入成功'}："
            f"op={((result.get('op') or {}).get('op_id'))}  "
            f"item={result.get('item')}"
        )
    elif args.command == "conflicts":
        conflicts = result.get("conflicts") or []
        if not conflicts:
            print("没有并发冲突记录")
        for conflict in conflicts:
            print(f"- {conflict['sku']}: {conflict['resolution']}")
    else:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
