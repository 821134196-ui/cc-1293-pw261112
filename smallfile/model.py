"""领域模型：逻辑区间、段状态机与读结果。

地址空间约定
------------
每个文件的逻辑字节地址是 ``[0, hwm)`` 的连续坐标。每次 ``reserve`` 从
当前高水位 ``hwm`` 处切出一段连续区间，并按客户端给出的段长列表继续切分。
因此所有 ``Extent`` 恰好构成 ``[0, hwm)`` 的一个划分（partition）：

* 相邻段区间首尾相接，不重叠、不复用偏移；
* 慢客户端持有的未填段不会阻塞后续预留拿到更高偏移 —— 它只会在地址
  空间里留下一个 ``pending`` 洞；
* 取消只把仍处于 ``pending`` 的段改成 ``released``，已 ``filled`` 的段
  不可撤销。
"""

from __future__ import annotations

import enum
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Optional


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


class State(str, enum.Enum):
    """单个逻辑段区间的决定状态。"""

    PENDING = "pending"
    """已预留、数据未到或尚未确认 —— 结果未决定（未决定的洞口）。"""

    FILLED = "filled"
    """字节已写入真实数据文件并经 WAL 提交 —— 已决定，不可变。"""

    RELEASED = "released"
    """取消释放 —— 已决定的洞，该区间永远不会再有数据。"""

    @property
    def is_decided(self) -> bool:
        return self is not State.PENDING


class ReadStatus(str, enum.Enum):
    """一次读取的边界结论。

    关键不变量：只要还存在 ``pending`` 洞口或文件尚未封存，读取结果都
    不可能是 ``EOF``。
    """

    COMPLETE = "complete"
    """请求的字节区间已全部由 filled 段满足。"""

    PENDING = "pending"
    """在请求路径上遇到未决定洞口（或开放尾部），调用方应等待/轮询。"""

    GAP = "gap"
    """遇到已取消的决定洞；有序模式无法越过，有洞索引可跳过继续。"""

    OPEN_END = "open_end"
    """读到当前高水位且全部已填，但文件未封存，之后可能追加。"""

    EOF = "eof"
    """文件已封存（sealed）且读取到达逻辑末尾 —— 这才是真 EOF。"""


# ---------------------------------------------------------------------------
# 错误类型
# ---------------------------------------------------------------------------


class ServiceError(Exception):
    """服务层所有可预期错误的基类。"""

    http_status = 500


class NotFoundError(ServiceError):
    http_status = 404


class BadRequestError(ServiceError):
    http_status = 400


class ConflictError(ServiceError):
    http_status = 409


class ReservationCanceledError(ConflictError):
    """向已取消预留中仍被释放的段写数据。"""

    http_status = 409


class HoleError(ServiceError):
    """导出/装配时遇到不允许存在的洞。"""

    http_status = 409


class TransportTimeout(ServiceError):
    """客户端请求在等待预算内未拿到响应（服务端可能仍在处理）。"""

    http_status = 408


# ---------------------------------------------------------------------------
# 区间与视图
# ---------------------------------------------------------------------------


@dataclass
class Extent:
    """逻辑地址空间中的一个段区间（划分的最小单元）。"""

    start: int
    end: int
    state: State = State.PENDING
    rid: str = ""
    seg: int = -1
    crc32: Optional[int] = None
    filled_at: Optional[float] = None

    @property
    def length(self) -> int:
        return self.end - self.start

    @property
    def interval(self) -> tuple[int, int]:
        return (self.start, self.end)

    def to_dict(self) -> dict[str, Any]:
        return {
            "start": self.start,
            "end": self.end,
            "length": self.length,
            "state": self.state.value,
            "rid": self.rid,
            "seg": self.seg,
            "crc32": self.crc32,
            "filled_at": self.filled_at,
        }

    @classmethod
    def from_event(cls, d: dict[str, Any]) -> "Extent":
        return cls(
            start=int(d["start"]),
            end=int(d["end"]),
            state=State(d.get("state", State.PENDING.value)),
            rid=d.get("rid", ""),
            seg=int(d.get("seg", -1)),
            crc32=d.get("crc32"),
            filled_at=d.get("filled_at"),
        )


@dataclass
class Reservation:
    """一次多段写入拿到的逻辑预留区间及其全部段。"""

    rid: str
    fid: str
    base: int
    segments: list[Extent] = field(default_factory=list)
    created_at: float = field(default_factory=time.time)
    canceled: bool = False

    @property
    def end(self) -> int:
        return self.segments[-1].end if self.segments else self.base

    @property
    def total_length(self) -> int:
        return sum(e.length for e in self.segments)

    def segment(self, index: int) -> Extent:
        if index < 0 or index >= len(self.segments):
            raise BadRequestError(
                f"segment index {index} out of range (0..{len(self.segments) - 1})"
            )
        return self.segments[index]

    def ranges_by_state(self, state: State) -> list[tuple[int, int]]:
        return [(e.start, e.end) for e in self.segments if e.state is state]

    def to_view(self) -> "ReservationView":
        return ReservationView(
            rid=self.rid,
            fid=self.fid,
            base=self.base,
            end=self.end,
            total_length=self.total_length,
            canceled=self.canceled,
            created_at=self.created_at,
            segments=[e.to_dict() for e in self.segments],
            filled_ranges=[list(r) for r in self.ranges_by_state(State.FILLED)],
            pending_ranges=[list(r) for r in self.ranges_by_state(State.PENDING)],
            released_ranges=[list(r) for r in self.ranges_by_state(State.RELEASED)],
        )


@dataclass
class FileInfo:
    fid: str
    name: str
    hwm: int
    sealed: bool
    created_at: float

    def __getitem__(self, key: str) -> Any:
        # 允许与 HTTP/字典视图一致的 ``info["fid"]`` 写法。
        return self.to_dict()[key]

    def get(self, key: str, default: Any = None) -> Any:
        return self.to_dict().get(key, default)

    def to_dict(self) -> dict[str, Any]:
        return {
            "fid": self.fid,
            "name": self.name,
            "hwm": self.hwm,
            "sealed": self.sealed,
            "created_at": self.created_at,
        }


@dataclass
class ReservationView:
    rid: str
    fid: str
    base: int
    end: int
    total_length: int
    canceled: bool
    created_at: float
    segments: list[dict[str, Any]]
    filled_ranges: list[list[int]]
    pending_ranges: list[list[int]]
    released_ranges: list[list[int]]

    def to_dict(self) -> dict[str, Any]:
        return {
            "rid": self.rid,
            "fid": self.fid,
            "base": self.base,
            "end": self.end,
            "total_length": self.total_length,
            "canceled": self.canceled,
            "created_at": self.created_at,
            "segments": self.segments,
            "filled_ranges": [list(r) for r in self.filled_ranges],
            "pending_ranges": [list(r) for r in self.pending_ranges],
            "released_ranges": [list(r) for r in self.released_ranges],
        }


@dataclass
class Ack:
    rid: str
    seg: int
    start: int
    end: int
    crc32: int
    idempotent: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "rid": self.rid,
            "seg": self.seg,
            "start": self.start,
            "end": self.end,
            "length": self.end - self.start,
            "crc32": self.crc32,
            "idempotent": self.idempotent,
        }


@dataclass
class CancelResult:
    rid: str
    canceled: bool
    released: list[tuple[int, int]]
    retained_filled: list[tuple[int, int]]

    def to_dict(self) -> dict[str, Any]:
        return {
            "rid": self.rid,
            "canceled": self.canceled,
            "released_ranges": [list(r) for r in self.released],
            "retained_filled_ranges": [list(r) for r in self.retained_filled],
        }


@dataclass
class Hole:
    """读取路径上的一个洞（区间与性质）。"""

    start: int
    end: int
    kind: State  # PENDING（未决定）或 RELEASED（已取消）

    @property
    def length(self) -> int:
        return self.end - self.start

    def to_dict(self) -> dict[str, Any]:
        return {"start": self.start, "end": self.end, "length": self.length, "kind": self.kind.value}


@dataclass
class Chunk:
    """一段连续的已填字节。"""

    offset: int
    data: bytes

    @property
    def end(self) -> int:
        return self.offset + len(self.data)

    def to_dict_b64(self) -> dict[str, Any]:
        import base64

        return {"offset": self.offset, "length": len(self.data), "data_b64": base64.b64encode(self.data).decode("ascii")}


@dataclass
class ReadResult:
    fid: str
    mode: str  # "ordered" | "sparse"
    offset: int
    requested_length: Optional[int]
    status: ReadStatus
    chunks: list[Chunk] = field(default_factory=list)
    holes: list[Hole] = field(default_factory=list)
    next_offset: int = 0
    blocked_at: Optional[int] = None
    sealed: bool = False
    hwm: int = 0
    index_stats: Optional[dict[str, Any]] = None

    @property
    def eof(self) -> bool:
        """只有真 EOF 才为 True；pending/gap/open_end 都不是 EOF。"""

        return self.status is ReadStatus.EOF

    @property
    def data(self) -> bytes:
        """有序模式下即交付的连续字节；稀疏模式下为各已填段按序拼接。"""

        return b"".join(c.data for c in self.chunks)

    def to_dict(self, *, encode_data: bool = True) -> dict[str, Any]:
        d: dict[str, Any] = {
            "fid": self.fid,
            "mode": self.mode,
            "offset": self.offset,
            "requested_length": self.requested_length,
            "status": self.status.value,
            "eof": self.eof,
            "next_offset": self.next_offset,
            "blocked_at": self.blocked_at,
            "sealed": self.sealed,
            "hwm": self.hwm,
            "holes": [h.to_dict() for h in self.holes],
            "chunks": [
                c.to_dict_b64() if encode_data else {"offset": c.offset, "length": len(c.data)}
                for c in self.chunks
            ],
        }
        if self.index_stats is not None:
            d["index_stats"] = self.index_stats
        return d


@dataclass
class ExportResult:
    path: str
    size: int
    filled_bytes: int
    hole_ranges: list[Hole]
    holes_mode: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "size": self.size,
            "filled_bytes": self.filled_bytes,
            "holes_mode": self.holes_mode,
            "holes": [h.to_dict() for h in self.hole_ranges],
        }
