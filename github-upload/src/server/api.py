"""HTTP 接口：客户端读写、副本间 /sync，以及故障注入开关。"""
from __future__ import annotations

import json
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Optional
from urllib.parse import unquote, urlparse

from .replica import Replica

WEB_DIR = Path(__file__).resolve().parents[2] / "web"


class ReplicaHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, replica: Replica):
        self.replica = replica
        super().__init__(address, ApiHandler)


class ApiHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "CartCRDT/1.0"

    @property
    def replica(self) -> Replica:
        return self.server.replica  # type: ignore[attr-defined]

    # ---- 基础 ----
    def _cors(self) -> None:
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET,POST,PATCH,DELETE,OPTIONS")
        self.send_header(
            "Access-Control-Allow-Headers", "Content-Type,X-Idempotency-Key"
        )
        self.send_header("Access-Control-Max-Age", "86400")

    def _send_bytes(self, status: int, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self._cors()
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _send_json(self, status: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        self._send_bytes(status, body, "application/json; charset=utf-8")

    def _send_error_json(self, status: int, message: str) -> None:
        self._send_json(status, {"error": message, "status": status})

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > 1024 * 1024:
            raise ValueError("请求体过大")
        raw = self.rfile.read(length)
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"JSON 解析失败：{exc}") from exc
        if not isinstance(payload, dict):
            raise ValueError("请求体必须是 JSON 对象")
        return payload

    def _client_op_id(self, payload: dict) -> Optional[str]:
        value = payload.get("opId") or self.headers.get("X-Idempotency-Key")
        if value is None:
            return None
        value = str(value).strip()
        return value or None

    def _path(self) -> str:
        return urlparse(self.path).path

    def log_message(self, fmt: str, *args) -> None:
        # 只打印 5xx，避免演示时终端被刷屏；细节看 /debug/state。
        if len(args) >= 2 and str(args[1]).startswith("5"):
            print(f"[{self.replica.id}] {fmt % args}")

    # ---- GET ----
    def do_GET(self) -> None:
        path = self._path()
        try:
            if path in ("/", "/index.html"):
                self._serve_web()
            elif path == "/health":
                self._send_json(200, self.replica.health_payload())
            elif path == "/cart":
                self._send_json(200, self.replica.cart_payload())
            elif path == "/ops":
                self._send_json(200, self.replica.ops_payload())
            elif path == "/debug/state":
                self._send_json(200, self.replica.debug_payload())
            elif path == "/conflicts":
                payload = self.replica.debug_payload()
                self._send_json(
                    200,
                    {"replica": payload["replica"], "conflicts": payload["conflicts"]},
                )
            elif path == "/favicon.ico":
                self.send_response(204)
                self.send_header("Content-Length", "0")
                self._cors()
                self.end_headers()
            else:
                self._send_error_json(404, f"未知路径：{path}")
        except Exception as exc:  # pragma: no cover - 防御性兜底
            traceback.print_exc()
            self._send_error_json(500, f"服务器内部错误：{exc}")

    def _serve_web(self) -> None:
        index = WEB_DIR / "index.html"
        if not index.exists():
            self._send_error_json(404, "web/index.html 不存在")
            return
        self._send_bytes(200, index.read_bytes(), "text/html; charset=utf-8")

    # ---- POST ----
    def do_POST(self) -> None:
        path = self._path()
        try:
            if path == "/cart/items":
                self._handle_add()
            elif path == "/sync":
                self._handle_sync()
            elif path == "/admin/fault":
                self._send_json(200, self.replica.set_faults(self._read_json()))
            elif path == "/admin/reset":
                self._send_json(200, self.replica.reset_faults())
            elif path == "/admin/sync":
                self._send_json(200, {"results": self.replica.force_sync()})
            else:
                self._send_error_json(404, f"未知路径：{path}")
        except PermissionError as exc:
            self._send_error_json(403, str(exc))
        except ValueError as exc:
            self._send_error_json(400, str(exc))
        except Exception as exc:  # pragma: no cover
            traceback.print_exc()
            self._send_error_json(500, f"服务器内部错误：{exc}")

    def _handle_add(self) -> None:
        payload = self._read_json()
        sku = payload.get("sku")
        qty = payload.get("qty", 1)
        if not isinstance(sku, str):
            raise ValueError("缺少字符串字段 sku")
        if isinstance(qty, bool) or not isinstance(qty, int):
            raise ValueError("qty 必须是整数")
        result = self.replica.local_add(
            sku, qty, client_op_id=self._client_op_id(payload)
        )
        if self._drop_if_needed(result):
            return
        status = 200 if result.get("duplicate") else 201
        self._send_mutation(status, result)

    def _handle_sync(self) -> None:
        payload = self._read_json()
        requester = str(payload.get("from") or "unknown")
        vv = payload.get("vv") or {}
        if not isinstance(vv, dict):
            raise ValueError("vv 必须是对象")
        limit = payload.get("limit", 200)
        result = self.replica.build_sync_response(requester, vv, int(limit))
        self._send_json(200, result)

    # ---- PATCH / DELETE ----
    def do_PATCH(self) -> None:
        path = self._path()
        if not path.startswith("/cart/items/"):
            self._send_error_json(404, f"未知路径：{path}")
            return
        sku = unquote(path[len("/cart/items/"):])
        try:
            payload = self._read_json()
            qty = payload.get("qty")
            if isinstance(qty, bool) or not isinstance(qty, int):
                raise ValueError("qty 必须是整数")
            result = self.replica.local_set_qty(
                sku, qty, client_op_id=self._client_op_id(payload)
            )
            if self._drop_if_needed(result):
                return
            self._send_mutation(200, result)
        except KeyError:
            self._send_error_json(404, f"商品不存在：{sku}")
        except ValueError as exc:
            self._send_error_json(400, str(exc))
        except Exception as exc:  # pragma: no cover
            traceback.print_exc()
            self._send_error_json(500, f"服务器内部错误：{exc}")

    def do_DELETE(self) -> None:
        path = self._path()
        if not path.startswith("/cart/items/"):
            self._send_error_json(404, f"未知路径：{path}")
            return
        sku = unquote(path[len("/cart/items/"):])
        try:
            payload = self._read_json()
            result = self.replica.local_remove(
                sku, client_op_id=self._client_op_id(payload)
            )
            if self._drop_if_needed(result):
                return
            self._send_mutation(200, result)
        except ValueError as exc:
            self._send_error_json(400, str(exc))
        except Exception as exc:  # pragma: no cover
            traceback.print_exc()
            self._send_error_json(500, f"服务器内部错误：{exc}")

    def do_OPTIONS(self) -> None:
        self.send_response(204)
        self.send_header("Content-Length", "0")
        self._cors()
        self.end_headers()

    # ---- 响应 ----
    def _drop_if_needed(self, result: dict) -> bool:
        if result.get("op") is None or result.get("duplicate"):
            return False
        if self.replica.should_drop_response():
            # op 已落盘生效，只是故意把响应丢在路上。
            self.close_connection = True
            return True
        return False

    def _send_mutation(self, status: int, result: dict) -> None:
        cart = self.replica.cart_payload()
        self._send_json(
            status,
            {
                "replica": self.replica.id,
                "duplicate": bool(result.get("duplicate")),
                "op": result.get("op"),
                "item": result.get("item"),
                "removed": result.get("removed"),
                "vv": cart["vv"],
                "sync_vv": cart["sync_vv"],
                "lamport": cart["lamport"],
                "server_time": cart["server_time"],
            },
        )
