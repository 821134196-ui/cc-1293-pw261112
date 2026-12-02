"""真实数据文件面：每个逻辑文件对应磁盘上一个真实 regular file。

段字节通过 ``os.pwrite`` 写到逻辑偏移；预留时用 ``ftruncate`` 把文件
长度推到逻辑高水位，未填区间因此成为文件系统层面的稀疏洞（读出来是零，
但索引才是状态权威 —— 调用方绝不允许把这些零当成数据或 EOF）。
"""

from __future__ import annotations

import os
from pathlib import Path


class DataFile:
    """对单个 backing file 的薄封装，所有方法都是进程内线程安全的
    （调用方按文件持锁串行化）。"""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.fd = os.open(str(self.path), os.O_RDWR | os.O_CREAT, 0o644)

    def pwrite(self, offset: int, data: bytes) -> int:
        if not data:
            return 0
        written = os.pwrite(self.fd, data, offset)
        if written != len(data):  # 常规文件上不应发生，兜底循环
            view = memoryview(data)
            pos = offset + written
            while written < len(data):
                n = os.pwrite(self.fd, view[written:], pos)
                written += n
                pos += n
        return written

    def pread(self, offset: int, length: int) -> bytes:
        if length <= 0:
            return b""
        chunks: list[bytes] = []
        remaining = length
        pos = offset
        while remaining > 0:
            buf = os.pread(self.fd, remaining, pos)
            if not buf:
                break
            chunks.append(buf)
            pos += len(buf)
            remaining -= len(buf)
        return b"".join(chunks)

    def resize(self, size: int) -> None:
        os.ftruncate(self.fd, size)

    def sync(self) -> None:
        os.fsync(self.fd)

    def size(self) -> int:
        return os.fstat(self.fd).st_size

    def close(self) -> None:
        try:
            os.close(self.fd)
        except OSError:
            pass

    def __enter__(self) -> "DataFile":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
