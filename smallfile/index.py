"""两种读取索引及其成本统计。

服务的权威状态是 ``list[Extent]`` —— 它本身就是按逻辑地址有序的段划分
（预留时按偏移顺序追加，状态迁移只改状态不改位置）。两种索引在同一份
划分上实现不同的读取策略，便于公平比较。

1. :class:`OrderPreservingIndex`（保留顺序）
   游标式顺序扫描：从起点逐条推进段记录，相邻 filled 段合并成一次读；
   遇到第一个非 filled 段立即停止并产出 ``pending`` / ``released`` 边界。
   * 索引成本：与“已交付的连续段数”线性相关，顺序推进无二分；
   * 语义边界：只能交付连续已填前缀，绝不越过洞口。

2. :class:`HoleAwareIndex`（允许有洞）
   二分定位请求起点（O(log n) 次比较），再枚举请求区间内的全部段：
   filled 段合并为读 run，pending/released 段作为洞输出并继续。
   * 索引成本：O(log n + k)，k 为区间内相交段数（含洞记录）；
   * 语义边界：可越过洞口交付后续数据，并显式携带洞清单。

``read_fn(offset, length)`` 是数据面读取回调（服务里是
``DataFile.pread``，基准里是内存缓冲切片）；每次实际发起的读都会计入
``read_ops`` / ``bytes_read``，与索引遍历成本分开统计。
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Callable, Optional

from .model import Extent, Hole, State

ReadFn = Callable[[int, int], bytes]


@dataclass
class IndexStats:
    strategy: str
    record_visits: int = 0
    binary_comparisons: int = 0
    locate_calls: int = 0
    read_ops: int = 0
    bytes_read: int = 0
    runs_emitted: int = 0
    holes_emitted: int = 0
    elapsed_ns: int = 0

    def to_dict(self) -> dict:
        return {
            "strategy": self.strategy,
            "record_visits": self.record_visits,
            "binary_comparisons": self.binary_comparisons,
            "locate_calls": self.locate_calls,
            "read_ops": self.read_ops,
            "bytes_read": self.bytes_read,
            "runs_emitted": self.runs_emitted,
            "holes_emitted": self.holes_emitted,
            "elapsed_us": round(self.elapsed_ns / 1000, 3),
        }


@dataclass
class IndexScan:
    chunks: list[tuple[int, bytes]] = field(default_factory=list)
    holes: list[Hole] = field(default_factory=list)
    reason: str = "end"
    # satisfied=请求长度已满足；pending/released=在洞口停止；end=走到划分末尾
    stop_index: int = 0
    next_offset: int = 0
    reached_end: bool = False
    stats: Optional[IndexStats] = None

    @property
    def data(self) -> bytes:
        return b"".join(d for _, d in self.chunks)


def locate_index(
    extents: list[Extent], offset: int, stats: Optional[IndexStats] = None
) -> int:
    """返回满足 ``extents[i].start <= offset`` 的最大下标；无则 -1。

    对连续划分，``offset < hwm`` 时该段包含 offset（边界点归后一段？
    注意边界 offset == extents[i+1].start 时返回 i+1，即边界属于后一段，
    与 ``[start, end)`` 语义一致）。
    """

    if not extents or offset < 0:
        return -1
    lo, hi = 0, len(extents)
    while lo < hi:
        mid = (lo + hi) // 2
        if stats is not None:
            stats.binary_comparisons += 1
        if extents[mid].start <= offset:
            lo = mid + 1
        else:
            hi = mid
    return lo - 1


def _new_stats(strategy: str, stats: Optional[IndexStats]) -> IndexStats:
    return stats if stats is not None else IndexStats(strategy)


class OrderPreservingIndex:
    """保留顺序的游标索引：只读连续已填前缀，遇洞即停。"""

    name = "ordered"

    def locate(self, extents: list[Extent], offset: int, stats: IndexStats) -> int:
        stats.locate_calls += 1
        return locate_index(extents, offset, stats)

    def scan(
        self,
        extents: list[Extent],
        read_fn: ReadFn,
        offset: int = 0,
        length: Optional[int] = None,
        stats: Optional[IndexStats] = None,
    ) -> IndexScan:
        stats = _new_stats(self.name, stats)
        t0 = time.perf_counter_ns()
        scan = IndexScan(stats=stats)
        n = len(extents)
        if n == 0:
            scan.reason = "end"
            scan.reached_end = True
            scan.next_offset = offset
            stats.elapsed_ns = time.perf_counter_ns() - t0
            return scan

        req_end = None if length is None else offset + length
        total_end = extents[-1].end
        if offset >= total_end:
            scan.reason = "end"
            scan.reached_end = True
            scan.next_offset = offset
            stats.elapsed_ns = time.perf_counter_ns() - t0
            return scan

        # 从 0 开始的顺序扫描用游标直取首段（O(1)，无需二分）；
        # 任意偏移的 seek 才付出一次二分定位。
        i = 0 if offset == 0 else self.locate(extents, offset, stats)
        pos = offset

        while 0 <= i < n:
            e = extents[i]
            stats.record_visits += 1

            if e.state is not State.FILLED:
                lo = max(e.start, offset)
                hi = e.end if req_end is None else min(e.end, req_end)
                scan.holes.append(Hole(lo, hi, e.state))
                stats.holes_emitted += 1
                scan.reason = "pending" if e.state is State.PENDING else "released"
                scan.stop_index = i
                scan.next_offset = e.start
                break

            # 合并相邻的 filled 段为一个读 run。
            run_start = pos
            run_end = e.end
            j = i + 1
            while j < n and extents[j].state is State.FILLED and extents[j].start == run_end:
                stats.record_visits += 1
                run_end = extents[j].end
                j += 1

            if req_end is not None and run_end > req_end:
                run_end = req_end
            if run_end > run_start:
                data = read_fn(run_start, run_end - run_start)
                stats.read_ops += 1
                stats.bytes_read += len(data)
                stats.runs_emitted += 1
                scan.chunks.append((run_start, data))
            pos = run_end

            if req_end is not None and pos >= req_end:
                scan.reason = "satisfied"
                scan.stop_index = j - 1
                scan.next_offset = pos
                break

            i = j
        else:
            scan.reason = "end"
            scan.reached_end = True
            scan.next_offset = pos

        stats.elapsed_ns = time.perf_counter_ns() - t0
        return scan

    def point_read(
        self,
        extents: list[Extent],
        read_fn: ReadFn,
        offset: int,
        size: int,
        stats: Optional[IndexStats] = None,
    ) -> tuple[Optional[bytes], Optional[Hole], IndexStats]:
        """在保留顺序索引上做随机点读（仍需二分定位）。"""

        stats = _new_stats(self.name, stats)
        t0 = time.perf_counter_ns()
        i = self.locate(extents, offset, stats)
        if i < 0:
            stats.elapsed_ns = time.perf_counter_ns() - t0
            return None, None, stats
        e = extents[i]
        stats.record_visits += 1
        if e.state is not State.FILLED:
            hole = Hole(max(e.start, offset), min(e.end, offset + size), e.state)
            stats.holes_emitted += 1
            stats.elapsed_ns = time.perf_counter_ns() - t0
            return None, hole, stats
        start = max(e.start, offset)
        end = min(e.end, offset + size)
        data = read_fn(start, end - start)
        stats.read_ops += 1
        stats.bytes_read += len(data)
        stats.runs_emitted += 1
        stats.elapsed_ns = time.perf_counter_ns() - t0
        return data, None, stats


class HoleAwareIndex:
    """允许有洞的稀疏区间索引：二分定位 + 全区间枚举，可绕洞交付。"""

    name = "sparse"

    def locate(self, extents: list[Extent], offset: int, stats: IndexStats) -> int:
        stats.locate_calls += 1
        return locate_index(extents, offset, stats)

    def scan(
        self,
        extents: list[Extent],
        read_fn: ReadFn,
        offset: int = 0,
        length: Optional[int] = None,
        stats: Optional[IndexStats] = None,
    ) -> IndexScan:
        stats = _new_stats(self.name, stats)
        t0 = time.perf_counter_ns()
        scan = IndexScan(stats=stats)
        n = len(extents)
        if n == 0:
            scan.reason = "end"
            scan.reached_end = True
            scan.next_offset = offset
            stats.elapsed_ns = time.perf_counter_ns() - t0
            return scan

        total_end = extents[-1].end
        req_end = total_end if length is None else min(offset + length, total_end)
        if offset >= total_end or req_end <= offset:
            scan.reason = "end" if offset >= total_end else "satisfied"
            scan.reached_end = offset >= total_end
            scan.next_offset = offset
            stats.elapsed_ns = time.perf_counter_ns() - t0
            return scan

        i = self.locate(extents, offset, stats)
        run_start: Optional[int] = None
        run_end: int = 0

        def flush_run() -> None:
            nonlocal run_start, run_end
            if run_start is not None and run_end > run_start:
                data = read_fn(run_start, run_end - run_start)
                stats.read_ops += 1
                stats.bytes_read += len(data)
                stats.runs_emitted += 1
                scan.chunks.append((run_start, data))
            run_start = None
            run_end = 0

        j = i
        while j < n and extents[j].start < req_end:
            e = extents[j]
            stats.record_visits += 1
            lo = max(e.start, offset)
            hi = min(e.end, req_end)

            if e.state is State.FILLED:
                if run_start is None:
                    run_start, run_end = lo, hi
                elif run_end == lo:  # 相邻 filled，合并
                    run_end = hi
                else:
                    flush_run()
                    run_start, run_end = lo, hi
            else:
                flush_run()
                scan.holes.append(Hole(lo, hi, e.state))
                stats.holes_emitted += 1
            j += 1

        flush_run()

        if scan.holes:
            scan.reason = "pending" if any(h.kind is State.PENDING for h in scan.holes) else "released"
        elif length is not None and offset + length <= total_end:
            scan.reason = "satisfied"
        else:
            scan.reason = "end"
            scan.reached_end = True
        scan.stop_index = j - 1
        scan.next_offset = req_end
        stats.elapsed_ns = time.perf_counter_ns() - t0
        return scan

    def point_read(
        self,
        extents: list[Extent],
        read_fn: ReadFn,
        offset: int,
        size: int,
        stats: Optional[IndexStats] = None,
    ) -> tuple[Optional[bytes], Optional[Hole], IndexStats]:
        stats = _new_stats(self.name, stats)
        t0 = time.perf_counter_ns()
        i = self.locate(extents, offset, stats)
        if i < 0:
            stats.elapsed_ns = time.perf_counter_ns() - t0
            return None, None, stats
        e = extents[i]
        stats.record_visits += 1
        if e.state is not State.FILLED:
            hole = Hole(max(e.start, offset), min(e.end, offset + size), e.state)
            stats.holes_emitted += 1
            stats.elapsed_ns = time.perf_counter_ns() - t0
            return None, hole, stats
        start = max(e.start, offset)
        end = min(e.end, offset + size)
        data = read_fn(start, end - start)
        stats.read_ops += 1
        stats.bytes_read += len(data)
        stats.runs_emitted += 1
        stats.elapsed_ns = time.perf_counter_ns() - t0
        return data, None, stats
