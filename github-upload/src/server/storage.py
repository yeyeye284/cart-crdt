"""持久化：WAL 记操作流水，meta.json 记本副本的序号水位。

先写盘再改内存，崩溃后能重放；序号单独存，WAL 被删也不会和旧 op 撞号。
"""
from __future__ import annotations

import json
import os
import tempfile
import threading
from pathlib import Path
from typing import Iterable, List

from ..crdt.ops import Op


class WAL:
    """只追加的操作日志：写一行 fsync 一次，开机逐行重放。"""

    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._handle = open(self.path, "a", encoding="utf-8", buffering=1)

    def append(self, op: Op) -> None:
        line = json.dumps(op.to_dict(), ensure_ascii=False, separators=(",", ":"))
        with self._lock:
            self._handle.write(line + "\n")
            self._handle.flush()
            os.fsync(self._handle.fileno())

    def read_all(self) -> List[Op]:
        if not self.path.exists():
            return []
        ops: List[Op] = []
        with open(self.path, "r", encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    ops.append(Op.from_dict(json.loads(line)))
                except (json.JSONDecodeError, KeyError, ValueError):
                    # 崩溃可能留下半行，跳过它，不影响前面的记录。
                    continue
        return ops

    def line_count(self) -> int:
        if not self.path.exists():
            return 0
        with open(self.path, "r", encoding="utf-8") as handle:
            return sum(1 for line in handle if line.strip())

    def close(self) -> None:
        with self._lock:
            try:
                self._handle.close()
            except Exception:
                pass


class MetaStore:
    """单独保存 seq / lamport 水位，防止删了 WAL 后复用旧 op_id。"""

    def __init__(self, path: Path, replica: str):
        self.path = Path(path)
        self.replica = replica
        self.seq = 0
        self.lamport = 0
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.load()

    def load(self) -> None:
        if not self.path.exists():
            return
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            if data.get("replica") == self.replica:
                self.seq = max(self.seq, int(data.get("seq", 0)))
                self.lamport = max(self.lamport, int(data.get("lamport", 0)))
        except (json.JSONDecodeError, ValueError, OSError):
            pass

    def save(self, seq: int | None = None, lamport: int | None = None) -> None:
        if seq is not None:
            self.seq = max(self.seq, int(seq))
        if lamport is not None:
            self.lamport = max(self.lamport, int(lamport))
        payload = {
            "replica": self.replica,
            "seq": self.seq,
            "lamport": self.lamport,
        }
        fd, tmp = tempfile.mkstemp(prefix=".meta-", dir=str(self.path.parent))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, ensure_ascii=False)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, self.path)
        finally:
            if os.path.exists(tmp):
                try:
                    os.remove(tmp)
                except OSError:
                    pass
