"""实验夹具：起停三个副本、发 HTTP 请求、等它们收敛。

demo_partition.py 和 run_experiments.py 都基于它。
"""
from __future__ import annotations

import http.client
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional
from urllib import error, request

ROOT = Path(__file__).resolve().parents[1]


def http_json(
    url: str,
    method: str = "GET",
    payload: Optional[dict] = None,
    timeout: float = 5.0,
    allow_error: bool = False,
):
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = request.Request(url, data=data, headers=headers, method=method)
    try:
        with request.urlopen(req, timeout=timeout) as response:
            raw = response.read()
            return response.status, (json.loads(raw.decode("utf-8")) if raw else {})
    except error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            parsed = {"error": raw}
        if allow_error:
            return exc.code, parsed
        raise RuntimeError(f"{method} {url} -> HTTP {exc.code}: {parsed}") from exc
    except (
        error.URLError,
        http.client.RemoteDisconnected,
        ConnectionResetError,
        TimeoutError,
        OSError,
    ) as exc:
        if allow_error:
            return 0, {"error": f"{type(exc).__name__}: {exc}"}
        raise RuntimeError(f"{method} {url} 连接失败：{exc}") from exc


def pick_base_port(count: int = 4) -> int:
    for base in range(7200, 7900, 10):
        free = True
        for offset in range(1, count + 1):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                sock.bind(("127.0.0.1", base + offset))
            except OSError:
                free = False
            finally:
                sock.close()
            if not free:
                break
        if free:
            return base
    raise RuntimeError("找不到连续空闲端口")


class Cluster:
    def __init__(
        self,
        base_port: Optional[int] = None,
        data_root: Optional[str | Path] = None,
        replicas: Iterable[str] = ("A", "B", "C"),
        sync_interval: float = 0.3,
        pull_limit: int = 200,
        keep_data: bool = True,
    ):
        self.replicas = list(replicas)
        self.base_port = base_port or pick_base_port(4)
        stamp = time.strftime("%Y%m%d-%H%M%S")
        # 加随机后缀，避免同一秒创建的两个集群共用同一个数据目录。
        self.data_root = Path(
            data_root
            or ROOT / "runtime" / f"cluster-{stamp}-{os.getpid()}-{self.base_port}-{uuid.uuid4().hex[:6]}"
        )
        self.data_root.mkdir(parents=True, exist_ok=True)
        self.log_dir = self.data_root / "logs"
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.sync_interval = sync_interval
        self.pull_limit = pull_limit
        self.keep_data = keep_data
        self.urls: Dict[str, str] = {
            rid: f"http://127.0.0.1:{self.base_port + index + 1}"
            for index, rid in enumerate(self.replicas)
        }
        self.peer_map: Dict[str, Dict[str, str]] = {}
        for rid in self.replicas:
            self.peer_map[rid] = {
                other: self.urls[other] for other in self.replicas if other != rid
            }
        self._procs: Dict[str, subprocess.Popen] = {}
        self._log_handles: Dict[str, object] = {}
        self._extra_args: Dict[str, List[str]] = {}

    # ---- 生命周期 ----
    def _command(self, rid: str, extra_args: Optional[List[str]] = None) -> List[str]:
        data_dir = self.data_root / rid
        command = [
            sys.executable,
            "-m",
            "src.server",
            "--replica",
            rid,
            "--port",
            str(self.base_port + self.replicas.index(rid) + 1),
            "--data-dir",
            str(data_dir),
            "--sync-interval",
            str(self.sync_interval),
            "--pull-limit",
            str(self.pull_limit),
        ]
        for peer, url in self.peer_map.get(rid, {}).items():
            command.extend(["--peer", f"{peer}={url}"])
        command.extend(extra_args or self._extra_args.get(rid, []))
        return command

    def start(
        self,
        ids: Optional[Iterable[str]] = None,
        extra_args: Optional[Dict[str, List[str]]] = None,
    ) -> None:
        for rid in ids or self.replicas:
            if self.is_running(rid):
                continue
            if extra_args and rid in extra_args:
                self._extra_args[rid] = list(extra_args[rid])
            log_path = self.log_dir / f"{rid}.log"
            handle = open(log_path, "a", encoding="utf-8", buffering=1)
            env = dict(os.environ)
            env["PYTHONIOENCODING"] = "utf-8"
            kwargs = {}
            if os.name == "nt":
                kwargs["creationflags"] = 0x08000000  # CREATE_NO_WINDOW
            proc = subprocess.Popen(
                self._command(rid),
                cwd=str(ROOT),
                stdout=handle,
                stderr=subprocess.STDOUT,
                env=env,
                **kwargs,
            )
            self._procs[rid] = proc
            self._log_handles[rid] = handle
            self._extra_args.setdefault(rid, [])
        self.wait_ready([rid for rid in self._procs if self.is_running(rid)])

    def wait_ready(self, ids: Optional[Iterable[str]] = None, timeout: float = 12.0) -> None:
        deadline = time.time() + timeout
        targets = list(ids or self._procs.keys())
        for rid in targets:
            while True:
                if not self.is_running(rid):
                    raise RuntimeError(
                        f"副本 {rid} 启动后退出：\n{self.log_tail(rid)}"
                    )
                try:
                    status, _ = http_json(self.url(rid, "/health"), timeout=0.8)
                    if status == 200:
                        break
                except RuntimeError:
                    pass
                if time.time() > deadline:
                    raise RuntimeError(
                        f"副本 {rid} 在 {timeout}s 内未就绪：\n{self.log_tail(rid)}"
                    )
                time.sleep(0.08)

    def is_running(self, rid: str) -> bool:
        proc = self._procs.get(rid)
        return bool(proc and proc.poll() is None)

    def stop(self, rid: str, force: bool = False) -> None:
        proc = self._procs.pop(rid, None)
        if proc and proc.poll() is None:
            if force:
                proc.kill()
            else:
                proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=2)
        handle = self._log_handles.pop(rid, None)
        if handle:
            try:
                handle.close()
            except Exception:
                pass

    def stop_all(self) -> None:
        for rid in list(self._procs.keys()):
            self.stop(rid)

    def restart(
        self,
        rid: str,
        wipe_wal: bool = False,
        wipe_data: bool = False,
        extra_args: Optional[List[str]] = None,
        force_kill: bool = False,
    ) -> None:
        self.stop(rid, force=force_kill)
        data_dir = self.data_root / rid
        if wipe_data and data_dir.exists():
            shutil.rmtree(data_dir)
        elif wipe_wal:
            for name in ("wal.jsonl",):
                path = data_dir / name
                if path.exists():
                    path.unlink()
        if extra_args is not None:
            self._extra_args[rid] = list(extra_args)
        self.start([rid])

    def cleanup(self) -> None:
        self.stop_all()
        if self.keep_data or not self.data_root.exists():
            return
        # Windows 上子进程刚退出时文件句柄可能还没释放，多试几次再放弃。
        for _ in range(20):
            try:
                shutil.rmtree(self.data_root)
                return
            except OSError:
                time.sleep(0.25)
        try:
            shutil.rmtree(self.data_root)
        except OSError as exc:
            print(f"[warn] 无法清理临时目录 {self.data_root}: {exc}", file=sys.stderr)

    def __enter__(self) -> "Cluster":
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.cleanup()

    # ---- 请求 ----
    def url(self, rid: str, path: str) -> str:
        return self.urls[rid].rstrip("/") + path

    def get(self, rid: str, path: str):
        return http_json(self.url(rid, path))

    def post(self, rid: str, path: str, payload: Optional[dict] = None, allow_error=False):
        return http_json(
            self.url(rid, path), method="POST", payload=payload, allow_error=allow_error
        )

    def patch(self, rid: str, path: str, payload: dict, allow_error=False):
        return http_json(
            self.url(rid, path), method="PATCH", payload=payload, allow_error=allow_error
        )

    def delete(self, rid: str, path: str, payload: Optional[dict] = None, allow_error=False):
        return http_json(
            self.url(rid, path),
            method="DELETE",
            payload=payload,
            allow_error=allow_error,
        )

    def cart(self, rid: str) -> dict:
        return self.get(rid, "/cart")[1]

    def debug(self, rid: str) -> dict:
        return self.get(rid, "/debug/state")[1]

    def fault(self, rid: str, payload: dict) -> dict:
        return self.post(rid, "/admin/fault", payload)[1]

    def reset_faults(self, rid: str) -> dict:
        return self.post(rid, "/admin/reset", {})[1]

    def add(self, rid: str, sku: str, qty: int = 1, op_id: Optional[str] = None, allow_error=False):
        payload = {"sku": sku, "qty": qty}
        if op_id:
            payload["opId"] = op_id
        return self.post(rid, "/cart/items", payload, allow_error=allow_error)

    def set_qty(self, rid: str, sku: str, qty: int, op_id: Optional[str] = None):
        payload = {"qty": qty}
        if op_id:
            payload["opId"] = op_id
        return self.patch(rid, f"/cart/items/{sku}", payload)

    def remove(self, rid: str, sku: str, op_id: Optional[str] = None):
        payload = {}
        if op_id:
            payload["opId"] = op_id
        return self.delete(rid, f"/cart/items/{sku}", payload)

    def sync_now(self, rid: str) -> dict:
        return self.post(rid, "/admin/sync", {})[1]

    # ---- 等待与断言 ----
    def wait_until(
        self,
        predicate: Callable[[], bool],
        timeout: float = 8.0,
        interval: float = 0.12,
        message: str = "条件未满足",
    ) -> None:
        deadline = time.time() + timeout
        last_exc = None
        while time.time() < deadline:
            try:
                if predicate():
                    return
            except Exception as exc:
                last_exc = exc
            time.sleep(interval)
        suffix = f"（最后异常：{last_exc}）" if last_exc else ""
        raise AssertionError(f"{message}，超时 {timeout}s{suffix}")

    def items_of(self, rid: str) -> Dict[str, dict]:
        return {item["sku"]: item for item in self.cart(rid).get("items", [])}

    def converged(self, ids: Optional[Iterable[str]] = None, deep: bool = True) -> bool:
        targets = list(ids or [rid for rid in self._procs if self.is_running(rid)])
        if len(targets) < 2:
            return True
        if deep:
            states = [json.dumps(self.debug(rid)["state"], sort_keys=True) for rid in targets]
        else:
            states = [
                json.dumps(self.cart(rid).get("items", []), sort_keys=True)
                for rid in targets
            ]
        return len(set(states)) == 1

    def wait_converged(
        self,
        ids: Optional[Iterable[str]] = None,
        timeout: float = 10.0,
        deep: bool = True,
    ) -> None:
        self.wait_until(
            lambda: self.converged(ids, deep=deep),
            timeout=timeout,
            message="副本未在超时内收敛",
        )

    def log_tail(self, rid: str, lines: int = 30) -> str:
        path = self.log_dir / f"{rid}.log"
        if not path.exists():
            return "(无日志)"
        content = path.read_text(encoding="utf-8", errors="replace").splitlines()
        return "\n".join(content[-lines:])

    def print_status(self, ids: Optional[Iterable[str]] = None) -> None:
        targets = list(ids or self.replicas)
        for rid in targets:
            try:
                cart = self.cart(rid)
                items = ", ".join(
                    f'{item["sku"]}×{item["qty"]}' for item in cart.get("items", [])
                ) or "(空)"
                print(
                    f"  {rid}  items=[{items}]  VV={cart.get('vv')}  "
                    f"lamport={cart.get('lamport')}  ops={cart.get('op_count')}"
                )
            except Exception as exc:
                print(f"  {rid}  不可用：{exc}")
