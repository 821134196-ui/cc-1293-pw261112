"""追加式事件日志（WAL）。

每条事件是一行 JSON，并带一个对规范化载荷计算的 CRC32。写入流程为
``write -> flush -> fsync``，因此已返回成功的事件在崩溃后可重放。

崩溃可能发生在一行写入的中途，留下没有换行符的撕裂尾。:func:`read_wal`
在遇到第一条无法解析/校验失败的记录时，把它及其后字节判定为撕裂尾，
返回合法前缀长度；:class:`Wal` 在恢复时把文件截断到该偏移。

WAL 只存元数据与状态转移；段字节本身先写入真实数据文件并 fsync，
``segment_filled`` 事件是“该段已决定”的提交点。
"""

from __future__ import annotations

import json
import os
import threading
import time
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any


def canonical_bytes(payload: dict[str, Any]) -> bytes:
    return json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")


def encode_event(event: dict[str, Any]) -> bytes:
    """把事件编码为带 CRC 的一行（不含换行）。"""

    payload = {k: v for k, v in event.items() if k != "crc32"}
    crc = zlib.crc32(canonical_bytes(payload)) & 0xFFFFFFFF
    record = dict(payload)
    record["crc32"] = crc
    return canonical_bytes(record)


@dataclass
class WalScan:
    events: list[dict[str, Any]]
    valid_offset: int
    torn_tail: bytes
    bad_reason: str | None = None

    @property
    def had_torn_tail(self) -> bool:
        return bool(self.torn_tail)


def read_wal(path: str | Path) -> WalScan:
    """读取并校验整个 WAL，返回事件、合法前缀偏移与撕裂尾字节。"""

    p = Path(path)
    if not p.exists():
        return WalScan(events=[], valid_offset=0, torn_tail=b"")

    raw = p.read_bytes()
    events: list[dict[str, Any]] = []
    offset = 0

    for line in raw.splitlines(keepends=True):
        line_start = offset
        offset += len(line)
        body = line[:-1] if line.endswith(b"\n") else line

        if not body.strip():
            # 空行（通常是末尾换行产生的空段）直接跳过。
            continue

        try:
            record = json.loads(body.decode("utf-8"))
            if not isinstance(record, dict) or "crc32" not in record:
                raise ValueError("missing crc32")
            crc = int(record["crc32"])
            payload = {k: v for k, v in record.items() if k != "crc32"}
            expected = zlib.crc32(canonical_bytes(payload)) & 0xFFFFFFFF
            if crc != expected:
                raise ValueError("crc mismatch")
            events.append(record)
        except Exception as exc:  # 撕裂写或损坏：在此截断
            return WalScan(
                events=events,
                valid_offset=line_start,
                torn_tail=raw[line_start:],
                bad_reason=f"{type(exc).__name__}: {exc}",
            )

    return WalScan(events=events, valid_offset=len(raw), torn_tail=b"")


class Wal:
    """线程安全的追加日志句柄。"""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._fh = self.path.open("ab")
        self._seq = 0

    def append(self, event_type: str, **data: Any) -> dict[str, Any]:
        """追加一条事件并持久化；返回带 seq/ts/crc 的完整记录。"""

        with self._lock:
            self._seq += 1
            event: dict[str, Any] = {
                "v": 1,
                "seq": self._seq,
                "ts": time.time(),
                "type": event_type,
                "data": data,
            }
            line = encode_event(event) + b"\n"
            self._fh.write(line)
            self._fh.flush()
            os.fsync(self._fh.fileno())
            return json.loads(line.decode("utf-8"))

    def close(self) -> None:
        with self._lock:
            if not self._fh.closed:
                self._fh.flush()
                os.fsync(self._fh.fileno())
                self._fh.close()

    @property
    def seq(self) -> int:
        return self._seq
