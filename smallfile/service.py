"""文件服务核心：预留、点式写段、进度查询、取消、读取与日志恢复。

并发模型
--------
* 每个文件一个 :class:`FileState`，内含独立的 ``threading.RLock`` 与
  ``Condition``；所有该文件的状态迁移/数据 I/O 都在这把锁内串行。
* 全局注册表锁只在查/建文件时短暂持有；WAL 有自己的追加锁。
* 因此一个慢客户端卡在某个文件的请求体读取或慢速写入上时，只会占用
  该文件自己的锁/工作线程，不会堵住其它文件。

持久性与恢复
------------
数据面是 ``root/data/<fid>.dat`` 真实文件；元数据/状态转移是
``root/wal.log`` 追加事件。写段顺序：

1. ``pwrite`` 段字节到逻辑偏移并 ``fsync`` 数据文件；
2. 追加并 ``fsync`` ``segment_filled`` 事件（提交点）；
3. 更新内存状态并唤醒等待的读者。

重启时重放 WAL 重建全部预留/段状态；崩溃时未落 WAL 的写段仍表现为
pending，客户端可幂等重发。
"""

from __future__ import annotations

import os
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

from .backend import DataFile
from .index import (
    HoleAwareIndex,
    IndexStats,
    OrderPreservingIndex,
    locate_index,
)
from .model import (
    Ack,
    BadRequestError,
    CancelResult,
    Chunk,
    ConflictError,
    ExportResult,
    Extent,
    FileInfo,
    Hole,
    HoleError,
    NotFoundError,
    ReadResult,
    ReadStatus,
    Reservation,
    ReservationCanceledError,
    ReservationView,
    State,
    new_id,
)
from .wal import Wal, read_wal


@dataclass
class FileState:
    fid: str
    name: str
    data_path: Path
    lock: threading.RLock = field(default_factory=threading.RLock)
    hwm: int = 0
    sealed: bool = False
    created_at: float = field(default_factory=time.time)
    extents: list[Extent] = field(default_factory=list)
    reservations: dict[str, Reservation] = field(default_factory=dict)
    data: Optional[DataFile] = None
    cond: threading.Condition = field(init=False)

    def __post_init__(self) -> None:
        # Condition 复用同一把 RLock，使 wait 期间释放文件锁。
        self.cond = threading.Condition(self.lock)

    def reservation_of_segment(self, seg_extent: Extent) -> Optional[Reservation]:
        return self.reservations.get(seg_extent.rid)


class FileService:
    """可追加小文件服务（库形态）。

    Parameters
    ----------
    root:
        状态根目录；``wal.log`` 与 ``data/`` 位于其中。
    """

    def __init__(self, root: str | Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.data_dir = self.root / "data"
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.wal_path = self.root / "wal.log"

        self._registry_lock = threading.RLock()
        self._files: dict[str, FileState] = {}
        self._rid_index: dict[str, str] = {}  # rid -> fid
        self._closed = False

        self.recovery: dict[str, Any] = self._recover()
        self.wal = Wal(self.wal_path)
        # 恢复出的 WAL 序列号作为后续 seq 起点，避免 seq 重复。
        self.wal._seq = int(self.recovery.get("last_seq", 0))

        self.ordered_index = OrderPreservingIndex()
        self.sparse_index = HoleAwareIndex()

    # ------------------------------------------------------------------
    # 恢复
    # ------------------------------------------------------------------

    def _recover(self) -> dict[str, Any]:
        scan = read_wal(self.wal_path)
        truncated = 0
        torn_reason = scan.bad_reason
        if scan.had_torn_tail:
            # 撕裂尾：截断到最后一条完整记录之后。
            os.truncate(str(self.wal_path), scan.valid_offset)
            truncated = len(scan.torn_tail)

        counts: dict[str, int] = {}
        last_seq = 0
        for evt in scan.events:
            etype = evt.get("type", "?")
            counts[etype] = counts.get(etype, 0) + 1
            last_seq = max(last_seq, int(evt.get("seq", 0)))
            self._apply_event(evt, recovering=True)

        # 重放完成后，把每个真实数据文件兜底扩展到最终 hwm（只增不缩），
        # 覆盖“预留 WAL 已落盘但 ftruncate 前崩溃”的窗口。
        for fs in self._files.values():
            if fs.data is not None:
                try:
                    if fs.data.size() < fs.hwm:
                        fs.data.resize(fs.hwm)
                except OSError:
                    pass

        filled = sum(
            1
            for fs in self._files.values()
            for e in fs.extents
            if e.state is State.FILLED
        )
        pending = sum(
            1 for fs in self._files.values() for e in fs.extents if e.state is State.PENDING
        )
        released = sum(
            1 for fs in self._files.values() for e in fs.extents if e.state is State.RELEASED
        )
        return {
            "events_replayed": len(scan.events),
            "event_counts": counts,
            "last_seq": last_seq,
            "torn_tail_bytes_truncated": truncated,
            "torn_reason": torn_reason,
            "files_recovered": len(self._files),
            "extents_filled": filled,
            "extents_pending": pending,
            "extents_released": released,
        }

    def _apply_event(self, evt: dict[str, Any], *, recovering: bool) -> None:
        etype = evt["type"]
        d = evt.get("data", {})

        if etype == "file_created":
            fid = d["fid"]
            if fid in self._files:
                return
            fs = FileState(
                fid=fid,
                name=d.get("name", fid),
                data_path=self.data_dir / f"{fid}.dat",
                created_at=float(d.get("ts", evt.get("ts", time.time()))),
            )
            fs.data = DataFile(fs.data_path)
            self._files[fid] = fs
            return

        if etype == "reserved":
            fid = d["fid"]
            fs = self._files.get(fid)
            if fs is None:  # 容错：缺 file_created 时补建
                fs = FileState(fid=fid, name=fid, data_path=self.data_dir / f"{fid}.dat")
                fs.data = DataFile(fs.data_path)
                self._files[fid] = fs
            rid = d["rid"]
            if rid in fs.reservations:
                return
            base = int(d["base"])
            segs: list[Extent] = []
            for sd in d["segments"]:
                segs.append(
                    Extent(
                        start=int(sd["start"]),
                        end=int(sd["end"]),
                        state=State.PENDING,
                        rid=rid,
                        seg=int(sd["i"]),
                    )
                )
            res = Reservation(
                rid=rid,
                fid=fid,
                base=base,
                segments=segs,
                created_at=float(d.get("ts", evt.get("ts", time.time()))),
            )
            fs.reservations[rid] = res
            self._rid_index[rid] = fid
            fs.extents.extend(segs)
            fs.hwm = max(fs.hwm, res.end)
            # 注意：恢复期间不能在这里 ftruncate 到中间 hwm —— 重放按事件
            # 顺序推进，中间 hwm 可能小于文件最终长度，收缩会丢掉后续已写
            # 数据。统一在全部事件重放后做“只扩展”的兜底。
            return

        if etype == "segment_filled":
            fid = d["fid"]
            fs = self._files.get(fid)
            if fs is None:
                return
            rid = d["rid"]
            res = fs.reservations.get(rid)
            if res is None:
                return
            idx = int(d["i"])
            if idx < 0 or idx >= len(res.segments):
                return
            ext = res.segments[idx]
            ext.state = State.FILLED
            ext.crc32 = int(d["crc32"])
            ext.filled_at = float(evt.get("ts", time.time()))
            return

        if etype == "canceled":
            fid = d["fid"]
            fs = self._files.get(fid)
            if fs is None:
                return
            res = fs.reservations.get(d["rid"])
            if res is None:
                return
            for rd in d.get("released", []):
                idx = int(rd["i"])
                if 0 <= idx < len(res.segments):
                    ext = res.segments[idx]
                    if ext.state is State.PENDING:
                        ext.state = State.RELEASED
            res.canceled = True
            return

        if etype == "sealed":
            fs = self._files.get(d["fid"])
            if fs is not None:
                fs.sealed = True
            return
        # 未知事件类型：前向兼容，忽略。

    # ------------------------------------------------------------------
    # 生命周期
    # ------------------------------------------------------------------

    def close(self) -> None:
        with self._registry_lock:
            if self._closed:
                return
            self._closed = True
            self.wal.close()
            for fs in self._files.values():
                if fs.data is not None:
                    fs.data.close()

    def __enter__(self) -> "FileService":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _check_open(self) -> None:
        if self._closed:
            raise ServiceClosed("service is closed")

    # ------------------------------------------------------------------
    # 文件管理
    # ------------------------------------------------------------------

    def create_file(self, name: Optional[str] = None, fid: Optional[str] = None) -> FileInfo:
        self._check_open()
        with self._registry_lock:
            fid = fid or new_id("f")
            if fid in self._files:
                raise ConflictError(f"file id already exists: {fid}")
            display = name or f"file-{fid[2:8]}"
            self.wal.append("file_created", fid=fid, name=display)
            fs = FileState(
                fid=fid,
                name=display,
                data_path=self.data_dir / f"{fid}.dat",
            )
            fs.data = DataFile(fs.data_path)
            self._files[fid] = fs
            return FileInfo(
                fid=fid, name=display, hwm=0, sealed=False, created_at=fs.created_at
            )

    def list_files(self) -> list[FileInfo]:
        with self._registry_lock:
            return [
                FileInfo(fid=fs.fid, name=fs.name, hwm=fs.hwm, sealed=fs.sealed,
                         created_at=fs.created_at)
                for fs in self._files.values()
            ]

    def _get_file(self, fid: str) -> FileState:
        with self._registry_lock:
            fs = self._files.get(fid)
        if fs is None:
            raise NotFoundError(f"no such file: {fid}")
        return fs

    def _get_reservation(self, rid: str) -> tuple[FileState, Reservation]:
        with self._registry_lock:
            fid = self._rid_index.get(rid)
            fs = self._files.get(fid) if fid else None
            if fs is None:  # 兜底：线性扫描（rid 索引异常时）
                for candidate in self._files.values():
                    if rid in candidate.reservations:
                        fs = candidate
                        fid = candidate.fid
                        break
            if fs is None:
                raise NotFoundError(f"no such reservation: {rid}")
            res = fs.reservations.get(rid)
            if res is None:
                raise NotFoundError(f"no such reservation: {rid}")
            return fs, res

    def seal_file(self, fid: str) -> FileInfo:
        self._check_open()
        fs = self._get_file(fid)
        with fs.lock:
            if not fs.sealed:
                self.wal.append("sealed", fid=fid)
                fs.sealed = True
                fs.cond.notify_all()
            return FileInfo(fid=fs.fid, name=fs.name, hwm=fs.hwm, sealed=fs.sealed,
                            created_at=fs.created_at)

    # ------------------------------------------------------------------
    # 预留
    # ------------------------------------------------------------------

    def reserve(
        self,
        fid: str,
        segments: int | list[int],
        rid: Optional[str] = None,
    ) -> ReservationView:
        """为多段字节分配逻辑预留区间。

        ``segments`` 可以是单个整数（整段一个区间）或各段长度列表。
        返回的 :class:`ReservationView` 中 ``segments[i]`` 即第 i 段的
        逻辑 ``[start, end)``。
        """

        self._check_open()
        if isinstance(segments, int):
            seg_lengths = [segments]
        else:
            seg_lengths = list(segments)
        if not seg_lengths:
            raise BadRequestError("reserve requires at least one segment")
        if any(not isinstance(n, int) or n <= 0 for n in seg_lengths):
            raise BadRequestError("every segment length must be a positive integer")

        fs = self._get_file(fid)
        with fs.lock:
            if fs.sealed:
                raise ConflictError(f"file {fid} is sealed; no new reservations")
            rid = rid or new_id("r")
            if rid in fs.reservations:
                raise ConflictError(f"reservation id already exists: {rid}")

            base = fs.hwm
            payload_segs: list[dict[str, int]] = []
            extents: list[Extent] = []
            cursor = base
            for i, length in enumerate(seg_lengths):
                start, end = cursor, cursor + length
                payload_segs.append({"i": i, "start": start, "end": end, "length": length})
                extents.append(Extent(start=start, end=end, state=State.PENDING, rid=rid, seg=i))
                cursor = end

            self.wal.append(
                "reserved",
                rid=rid,
                fid=fid,
                base=base,
                segments=payload_segs,
            )

            res = Reservation(rid=rid, fid=fid, base=base, segments=extents)
            fs.reservations[rid] = res
            self._rid_index[rid] = fid
            fs.extents.extend(extents)
            fs.hwm = cursor
            # 把真实文件长度推到逻辑高水位：未填部分成为稀疏洞。
            assert fs.data is not None
            fs.data.resize(fs.hwm)
            fs.data.sync()
            fs.cond.notify_all()
            return res.to_view()

    # ------------------------------------------------------------------
    # 写段（点式投递，幂等重试）
    # ------------------------------------------------------------------

    def write_segment(
        self,
        rid: str,
        index: int,
        data: bytes,
        *,
        expected_crc32: Optional[int] = None,
    ) -> Ack:
        """把第 ``index`` 段字节写到其预留逻辑区间。

        同一段重复写相同字节是幂等的（超时重试安全）；已填但内容不同
        返回 409；已被取消释放的段返回 409。
        """

        self._check_open()
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise BadRequestError("segment data must be bytes")
        data = bytes(data)
        fs, res = self._get_reservation(rid)
        with fs.lock:
            ext = res.segment(index)  # 越界抛 BadRequest
            if len(data) != ext.length:
                raise BadRequestError(
                    f"segment {index} length mismatch: reserved {ext.length}, got {len(data)}"
                )

            crc = _crc32(data)
            if expected_crc32 is not None and int(expected_crc32) != crc:
                raise BadRequestError("provided crc32 does not match data")

            if ext.state is State.FILLED:
                if ext.crc32 == crc:
                    return Ack(rid, index, ext.start, ext.end, crc, idempotent=True)
                raise ConflictError(
                    f"segment {index} already filled with different bytes "
                    f"(crc {ext.crc32} != {crc})"
                )

            if ext.state is State.RELEASED:
                raise ReservationCanceledError(
                    f"reservation {rid} was canceled; segment {index} range "
                    f"[{ext.start},{ext.end}) was released"
                )

            # 数据面先落盘并 fsync，WAL 事件是提交点。
            assert fs.data is not None
            fs.data.pwrite(ext.start, data)
            fs.data.sync()
            self.wal.append(
                "segment_filled",
                rid=rid,
                fid=fs.fid,
                i=index,
                start=ext.start,
                end=ext.end,
                length=len(data),
                crc32=crc,
            )
            ext.state = State.FILLED
            ext.crc32 = crc
            ext.filled_at = time.time()
            fs.cond.notify_all()
            return Ack(rid, index, ext.start, ext.end, crc, idempotent=False)

    # ------------------------------------------------------------------
    # 查询
    # ------------------------------------------------------------------

    def reservation_status(self, rid: str) -> ReservationView:
        fs, res = self._get_reservation(rid)
        with fs.lock:
            return res.to_view()

    def file_status(self, fid: str) -> dict[str, Any]:
        fs = self._get_file(fid)
        with fs.lock:
            return {
                "fid": fs.fid,
                "name": fs.name,
                "hwm": fs.hwm,
                "sealed": fs.sealed,
                "extents": [e.to_dict() for e in fs.extents],
                "reservations": [r.to_view().to_dict() for r in fs.reservations.values()],
                "backing_file": str(fs.data_path),
                "backing_size": fs.data.size() if fs.data else 0,
                "recovery": self.recovery,
            }

    # ------------------------------------------------------------------
    # 取消：只释放未决定部分
    # ------------------------------------------------------------------

    def cancel_reservation(self, rid: str) -> CancelResult:
        self._check_open()
        fs, res = self._get_reservation(rid)
        with fs.lock:
            pending = [e for e in res.segments if e.state is State.PENDING]
            released_payload = [
                {"i": e.seg, "start": e.start, "end": e.end} for e in pending
            ]
            if released_payload:
                self.wal.append(
                    "canceled", rid=rid, fid=fs.fid, released=released_payload
                )
            for e in pending:
                e.state = State.RELEASED
            res.canceled = True
            fs.cond.notify_all()
            return CancelResult(
                rid=rid,
                canceled=True,
                released=[(e.start, e.end) for e in pending],
                retained_filled=res.ranges_by_state(State.FILLED),
            )

    # ------------------------------------------------------------------
    # 读取：两种索引语义
    # ------------------------------------------------------------------

    def read(
        self,
        fid: str,
        offset: int = 0,
        length: Optional[int] = None,
        mode: str = "ordered",
        wait: float = 0.0,
    ) -> ReadResult:
        """读取逻辑区间。

        mode="ordered"：保留顺序的连续流，遇第一个非 filled 段即停，
            返回 ``pending``/``gap``，绝不把洞口当 EOF；
        mode="sparse"：允许有洞的索引，枚举区间内全部段，返回所有可交付
            块与洞清单。
        ``wait>0`` 时若边界是 pending/open_end，在文件条件变量上等待
        状态变化（段填完/取消/新预留/封存），最多等待 ``wait`` 秒。
        """

        self._check_open()
        if offset < 0:
            raise BadRequestError("offset must be >= 0")
        if length is not None and length <= 0:
            raise BadRequestError("length must be positive")
        if mode not in ("ordered", "sparse"):
            raise BadRequestError("mode must be 'ordered' or 'sparse'")

        fs = self._get_file(fid)
        deadline = time.monotonic() + wait if wait and wait > 0 else None

        while True:
            with fs.cond:
                result = self._read_locked(fs, offset, length, mode)
                boundary = result.status in (ReadStatus.PENDING, ReadStatus.OPEN_END)
                if deadline is not None and boundary:
                    remaining = deadline - time.monotonic()
                    if remaining > 0:
                        fs.cond.wait(timeout=min(remaining, 0.25))
                        continue
                return result

    def _read_locked(
        self, fs: FileState, offset: int, length: Optional[int], mode: str
    ) -> ReadResult:
        assert fs.data is not None
        read_fn = fs.data.pread
        stats = IndexStats(strategy=mode)

        if mode == "ordered":
            scan = self.ordered_index.scan(
                fs.extents, read_fn, offset=offset, length=length, stats=stats
            )
            status = self._map_ordered_status(scan.reason, fs, offset, length)
            blocked = scan.next_offset if status is ReadStatus.PENDING else None
            result = ReadResult(
                fid=fs.fid,
                mode=mode,
                offset=offset,
                requested_length=length,
                status=status,
                chunks=[Chunk(off, data) for off, data in scan.chunks],
                holes=scan.holes,
                next_offset=scan.next_offset,
                blocked_at=blocked,
                sealed=fs.sealed,
                hwm=fs.hwm,
                index_stats=stats.to_dict(),
            )
            return result

        scan = self.sparse_index.scan(
            fs.extents, read_fn, offset=offset, length=length, stats=stats
        )
        status = self._map_sparse_status(scan.reason, scan.holes, fs, offset, length)
        return ReadResult(
            fid=fs.fid,
            mode=mode,
            offset=offset,
            requested_length=length,
            status=status,
            chunks=[Chunk(off, data) for off, data in scan.chunks],
            holes=scan.holes,
            next_offset=scan.next_offset,
            blocked_at=next((h.start for h in scan.holes if h.kind is State.PENDING), None),
            sealed=fs.sealed,
            hwm=fs.hwm,
            index_stats=stats.to_dict(),
        )

    @staticmethod
    def _map_ordered_status(
        reason: str, fs: FileState, offset: int, length: Optional[int]
    ) -> ReadStatus:
        if reason == "pending":
            return ReadStatus.PENDING
        if reason == "released":
            return ReadStatus.GAP
        if reason == "satisfied":
            return ReadStatus.COMPLETE
        # reason == "end"：走到划分末尾
        if length is not None and offset + length <= fs.hwm:
            return ReadStatus.COMPLETE
        return ReadStatus.EOF if fs.sealed else ReadStatus.OPEN_END

    @staticmethod
    def _map_sparse_status(
        reason: str,
        holes: list[Hole],
        fs: FileState,
        offset: int,
        length: Optional[int],
    ) -> ReadStatus:
        if any(h.kind is State.PENDING for h in holes):
            return ReadStatus.PENDING
        if any(h.kind is State.RELEASED for h in holes):
            return ReadStatus.GAP
        if reason == "satisfied":
            return ReadStatus.COMPLETE
        # 枚举到高水位末尾且无洞
        reaches_tail = length is None or offset + length >= fs.hwm
        if reaches_tail:
            return ReadStatus.EOF if fs.sealed else ReadStatus.OPEN_END
        return ReadStatus.COMPLETE

    def wait_for_settled(self, fid: str, timeout: float = 5.0) -> dict[str, Any]:
        """等待文件所有预留进入终态（无 pending 段）或超时。返回 file_status。"""

        fs = self._get_file(fid)
        deadline = time.monotonic() + timeout
        with fs.cond:
            while any(e.state is State.PENDING for e in fs.extents):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                fs.cond.wait(timeout=min(remaining, 0.25))
        return self.file_status(fid)

    # ------------------------------------------------------------------
    # 真实文件交付与导出
    # ------------------------------------------------------------------

    def assemble(self, fid: str, holes: str = "zero") -> bytes:
        """把文件装配成完整字节串（小文件）。

        holes="zero"   洞用零填充；
        holes="sparse" 语义同 zero（内存中无法表达稀疏），落盘导出时才是稀疏；
        holes="error"  存在任何非 filled 段时抛 :class:`HoleError`。
        """

        if holes not in ("zero", "sparse", "error"):
            raise BadRequestError("holes must be 'zero', 'sparse' or 'error'")
        fs = self._get_file(fid)
        with fs.lock:
            pending = [e for e in fs.extents if e.state is State.PENDING]
            released = [e for e in fs.extents if e.state is State.RELEASED]
            if holes == "error" and (pending or released):
                raise HoleError(
                    f"file {fid} has undecided/released holes: "
                    + ", ".join(f"[{e.start},{e.end})={e.state.value}" for e in pending + released)
                )
            out = bytearray(fs.hwm)
            assert fs.data is not None
            for e in fs.extents:
                if e.state is State.FILLED:
                    out[e.start:e.end] = fs.data.pread(e.start, e.length)
            return bytes(out)

    def export(self, fid: str, dest: str | Path, holes: str = "zero") -> ExportResult:
        """把逻辑文件交付为磁盘上的真实文件 ``dest``（原子替换）。

        holes="zero"   洞显式零填充（普通全尺寸文件）；
        holes="sparse" 只写 filled 区间并 ftruncate，洞是文件系统稀疏洞；
        holes="error"  有洞则失败。
        """

        if holes not in ("zero", "sparse", "error"):
            raise BadRequestError("holes must be 'zero', 'sparse' or 'error'")
        fs = self._get_file(fid)
        dest = Path(dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(f".{dest.name}.tmp-{os.getpid()}-{time.time_ns()}")

        with fs.lock:
            hole_extents = [e for e in fs.extents if e.state is not State.FILLED]
            if holes == "error" and hole_extents:
                raise HoleError(
                    f"file {fid} has holes; use holes='zero'|'sparse' to export"
                )

            fd = os.open(str(tmp), os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
            try:
                os.ftruncate(fd, fs.hwm)
                zero_buf = None
                filled_bytes = 0
                for e in fs.extents:
                    if e.state is State.FILLED:
                        assert fs.data is not None
                        payload = fs.data.pread(e.start, e.length)
                        os.pwrite(fd, payload, e.start)
                        filled_bytes += len(payload)
                    elif holes == "zero":
                        # 显式写零，交付一个完全分配、内容确定的普通文件。
                        if zero_buf is None or len(zero_buf) < e.length:
                            zero_buf = b"\x00" * max(e.length, 4096)
                        os.pwrite(fd, zero_buf[: e.length], e.start)
                    elif holes == "sparse":
                        # 保持 ftruncate 出的文件系统稀疏洞（读为零但不占块）。
                        pass
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp, dest)

        hole_ranges = [Hole(e.start, e.end, e.state) for e in hole_extents]
        return ExportResult(
            path=str(dest),
            size=fs.hwm,
            filled_bytes=filled_bytes,
            hole_ranges=hole_ranges,
            holes_mode=holes,
        )

    def backing_path(self, fid: str) -> Path:
        """服务自身维护的真实 backing 文件路径（含原生稀疏洞）。"""

        return self._get_file(fid).data_path

    # ------------------------------------------------------------------
    # 运维
    # ------------------------------------------------------------------

    def recovery_report(self) -> dict[str, Any]:
        return dict(self.recovery)


class ServiceClosed(RuntimeError):
    pass


def _crc32(data: bytes) -> int:
    import zlib

    return zlib.crc32(data) & 0xFFFFFFFF
