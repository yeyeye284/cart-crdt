"""用 Toxiproxy 注入真实 TCP 层故障（先 cd deploy && docker compose up --build）。

例：python -m scripts.fault.toxiproxy_ctl partition a2b b2a（另有 heal/latency 子命令）。
Toxiproxy 没有 duplicate toxic；重复投递请用 /admin/fault 的 duplicate_factor。
"""
from __future__ import annotations

import argparse
import json
import sys
from urllib import error, request

ADMIN = "http://127.0.0.1:8474"


def call(method: str, path: str, payload=None) -> dict | list:
    data = json.dumps(payload).encode() if payload is not None else None
    req = request.Request(
        ADMIN + path,
        data=data,
        headers={"Content-Type": "application/json"},
        method=method,
    )
    try:
        with request.urlopen(req, timeout=5) as response:
            raw = response.read()
            return json.loads(raw.decode()) if raw else {}
    except error.HTTPError as exc:
        raise RuntimeError(f"{method} {path} -> HTTP {exc.code}: {exc.read().decode()}") from exc


def proxies() -> list:
    return call("GET", "/proxies")


def set_enabled(name: str, enabled: bool) -> None:
    call("POST", f"/proxies/{name}", {"enabled": enabled})


def clear_toxics(name: str) -> None:
    proxy = call("GET", f"/proxies/{name}")
    for toxic in proxy.get("toxics") or []:
        call("DELETE", f"/proxies/{name}/toxics/{toxic['name']}")


def add_toxic(name: str, toxic_type: str, attributes: dict) -> None:
    call(
        "POST",
        f"/proxies/{name}/toxics",
        {"name": toxic_type, "type": toxic_type, "attributes": attributes},
    )


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Toxiproxy 故障控制")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("list")
    sub.add_parser("heal")
    partition = sub.add_parser("partition")
    partition.add_argument("names", nargs="+")
    enable = sub.add_parser("enable")
    enable.add_argument("names", nargs="+")
    latency = sub.add_parser("latency")
    latency.add_argument("name")
    latency.add_argument("ms", type=int)
    latency.add_argument("jitter", type=int, nargs="?", default=0)
    args = parser.parse_args(argv)

    try:
        if args.command == "list":
            for proxy in proxies():
                toxics = ", ".join(t["type"] for t in proxy.get("toxics") or []) or "-"
                print(
                    f"{proxy['name']:<5} listen={proxy['listen']:<18} "
                    f"upstream={proxy['upstream']:<18} enabled={proxy['enabled']} toxics={toxics}"
                )
        elif args.command == "partition":
            for name in args.names:
                set_enabled(name, False)
                print(f"已断开代理 {name}")
        elif args.command == "enable":
            for name in args.names:
                set_enabled(name, True)
                clear_toxics(name)
                print(f"已恢复代理 {name}")
        elif args.command == "heal":
            for proxy in proxies():
                set_enabled(proxy["name"], True)
                clear_toxics(proxy["name"])
            print("所有代理已恢复，toxics 已清空")
        elif args.command == "latency":
            add_toxic(args.name, "latency", {"latency": args.ms, "jitter": args.jitter})
            print(f"{args.name} 增加延迟 {args.ms}ms ± {args.jitter}ms")
    except Exception as exc:
        print(f"错误：{exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
