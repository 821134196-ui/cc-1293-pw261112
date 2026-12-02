"""两种索引的行为/成本结构测试，以及基准冒烟。"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from bench.compare_read_cost import build_buffer, build_partition, run_benchmark
from smallfile.index import HoleAwareIndex, OrderPreservingIndex, locate_index
from smallfile.model import State


def read_fn_factory(buf: bytearray):
    return lambda off, n: bytes(buf[off : off + n])


class IndexBehaviorTest(unittest.TestCase):
    def test_locate_boundary_semantics(self) -> None:
        exts = build_partition(4, 10, "all_filled")
        # 边界 offset=10 属于第 1 段（[10,20)）
        self.assertEqual(locate_index(exts, 10), 1)
        self.assertEqual(locate_index(exts, 0), 0)
        self.assertEqual(locate_index(exts, 39), 3)
        self.assertEqual(locate_index(exts, 40), 3)  # hwm 处归最后一段

    def test_all_filled_both_indexes_deliver_everything(self) -> None:
        n, L = 20, 64
        exts = build_partition(n, L, "all_filled")
        buf = build_buffer(exts, L)
        rf = read_fn_factory(buf)
        for cls in (OrderPreservingIndex, HoleAwareIndex):
            scan = cls().scan(exts, rf, 0, None)
            self.assertEqual(scan.reason, "end")
            self.assertEqual(len(scan.data), n * L)
            self.assertEqual(scan.stats.record_visits, n)

    def test_ordered_stops_at_first_hole_sparse_crosses(self) -> None:
        n, L = 10, 100
        exts = build_partition(n, L, "early_hole")  # 第 1 段 pending
        buf = build_buffer(exts, L)
        rf = read_fn_factory(buf)

        ordered = OrderPreservingIndex().scan(exts, rf, 0, None)
        self.assertEqual(ordered.reason, "pending")
        self.assertEqual(len(ordered.chunks), 1)
        self.assertEqual(ordered.data, bytes([0]) * L)  # 只有第 0 段
        self.assertEqual(ordered.holes[0].kind, State.PENDING)
        # 有序索引只访问到洞口段（0 和 1）
        self.assertEqual(ordered.stats.record_visits, 2)

        sparse = HoleAwareIndex().scan(exts, rf, 0, None)
        self.assertEqual(sparse.reason, "pending")
        # 两个 filled run：[0,100) 与 [200,1000)
        self.assertEqual([off for off, _ in sparse.chunks], [0, 200])
        self.assertEqual(sum(len(d) for _, d in sparse.chunks), 9 * L)
        self.assertEqual(sparse.stats.record_visits, n)  # 枚举全部段
        self.assertEqual(len(sparse.holes), 1)

    def test_released_hole_ordered_reports_gap(self) -> None:
        n, L = 6, 50
        exts = build_partition(n, L, "all_filled")
        exts[2].state = State.RELEASED  # 确定性地制造一个决定洞
        first = 2
        buf = build_buffer(exts, L)
        rf = read_fn_factory(buf)
        ordered = OrderPreservingIndex().scan(exts, rf, 0, None)
        self.assertEqual(ordered.reason, "released")
        self.assertEqual(ordered.stop_index, first)
        sparse = HoleAwareIndex().scan(exts, rf, 0, None)
        self.assertEqual(sparse.reason, "released")
        self.assertEqual(len(sparse.holes), 1)

    def test_range_scan_with_length(self) -> None:
        n, L = 8, 100
        exts = build_partition(n, L, "all_filled")
        buf = build_buffer(exts, L)
        rf = read_fn_factory(buf)
        scan = HoleAwareIndex().scan(exts, rf, offset=150, length=200)
        self.assertEqual(scan.reason, "satisfied")
        self.assertEqual(sum(len(d) for _, d in scan.chunks), 200)
        self.assertEqual(scan.chunks[0][0], 150)

    def test_benchmark_smoke_report(self) -> None:
        report = run_benchmark(n=120, seg_len=1024)
        self.assertEqual(report["config"]["n_segments"], 120)
        fs = report["full_scan"]["all_filled"]
        self.assertEqual(fs["ordered"]["record_visits"], 120)
        self.assertEqual(fs["sparse"]["record_visits"], 120)
        eh = report["full_scan"]["early_hole"]
        self.assertLess(eh["ordered"]["record_visits"], eh["sparse"]["record_visits"])
        # 点读统计存在
        self.assertIn("avg_comparisons_per_call", report["point_reads"]["all_filled"]["sparse"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
