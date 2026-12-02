"""核心语义测试：逻辑预留、点式投递、超时查询、取消、读取边界、并发隔离。"""

from __future__ import annotations

import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory

import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from smallfile.client import Client, InProcessTransport
from smallfile.model import (
    BadRequestError,
    ConflictError,
    ReadStatus,
    ReservationCanceledError,
    State,
)
from smallfile.service import FileService


class BlockingTransport:
    """让指定段的写阻塞在 gate 上，用于确定性地制造“请求超时”。"""

    def __init__(self, inner: InProcessTransport, block_index: int, gate: threading.Event):
        self.inner = inner
        self.block_index = block_index
        self.gate = gate

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def write_segment(self, rid, index, data, timeout=None):
        if index == self.block_index:
            self.gate.wait(timeout=10)
        return self.inner.write_segment(rid, index, data, timeout=timeout)


class CoreSemanticsTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = TemporaryDirectory()
        self.root = Path(self._tmp.name) / "store"
        self.svc = FileService(self.root)

    def tearDown(self) -> None:
        self.svc.close()
        self._tmp.cleanup()

    # -- 预留 -----------------------------------------------------------

    def test_reserve_returns_logical_partition(self) -> None:
        f = self.svc.create_file("a.bin")
        view = self.svc.reserve(f["fid"], [10, 20, 30])
        self.assertEqual(view.base, 0)
        self.assertEqual(view.end, 60)
        self.assertEqual([(s["start"], s["end"]) for s in view.segments],
                         [(0, 10), (10, 30), (30, 60)])
        self.assertTrue(all(s["state"] == State.PENDING.value for s in view.segments))
        # 高水位推进；后续预留拿到更高偏移（慢段不阻塞地址分配）
        view2 = self.svc.reserve(f["fid"], [5])
        self.assertEqual((view2.base, view2.end), (60, 65))
        status = self.svc.file_status(f["fid"])
        self.assertEqual(status["hwm"], 65)
        self.assertEqual(len(status["extents"]), 4)

    def test_reserve_validation(self) -> None:
        f = self.svc.create_file()
        with self.assertRaises(BadRequestError):
            self.svc.reserve(f["fid"], [0, 10])
        with self.assertRaises(BadRequestError):
            self.svc.reserve(f["fid"], [])
        with self.assertRaises(BadRequestError):
            self.svc.reserve(f["fid"], -3)

    # -- 点式写 ---------------------------------------------------------

    def test_pointwise_out_of_order_writes_and_idempotent_retry(self) -> None:
        f = self.svc.create_file()
        v = self.svc.reserve(f["fid"], [8, 16, 24])
        rid = v.rid
        payloads = [b"01234567", b"B" * 16, b"C" * 24]
        # 乱序：2 -> 0 -> 1
        ack2 = self.svc.write_segment(rid, 2, payloads[2])
        ack0 = self.svc.write_segment(rid, 0, payloads[0])
        ack1 = self.svc.write_segment(rid, 1, payloads[1])
        self.assertEqual(ack2.start, 24)  # 8 + 16
        # 数据确实落在真实 backing 文件的逻辑偏移
        backing = self.svc.backing_path(f["fid"])
        raw = backing.read_bytes()
        self.assertEqual(raw[0:8], payloads[0])
        self.assertEqual(raw[8:24], payloads[1])
        self.assertEqual(raw[24:48], payloads[2])
        # 重试相同字节：幂等
        retry = self.svc.write_segment(rid, 0, payloads[0])
        self.assertTrue(retry.idempotent)
        # 同段不同字节：冲突
        with self.assertRaises(ConflictError):
            self.svc.write_segment(rid, 0, b"9" * 8)
        # 长度不符
        with self.assertRaises(BadRequestError):
            self.svc.write_segment(rid, 1, b"short")
        # 越界段号
        with self.assertRaises(BadRequestError):
            self.svc.write_segment(rid, 9, b"x")
        status = self.svc.reservation_status(rid)
        self.assertEqual(status.filled_ranges, [[0, 8], [8, 24], [24, 48]])
        self.assertEqual(status.pending_ranges, [])

    # -- 超时 -> 查询 ---------------------------------------------------

    def test_timeout_then_query_filled_then_complete(self) -> None:
        f = self.svc.create_file("multi.bin")
        segments = [b"seg-0-" * 4, b"seg-1-" * 4, b"seg-2-" * 4]
        gate = threading.Event()
        transport = BlockingTransport(InProcessTransport(self.svc), block_index=1, gate=gate)
        client = Client(transport)
        try:
            outcome = client.upload(f["fid"], segments, timeout=0.3)
            self.assertTrue(outcome.timed_out)
            self.assertEqual(outcome.completed_indices, [0])
            self.assertIsNotNone(outcome.status)
            self.assertEqual(outcome.status["filled_ranges"], [[0, len(segments[0])]])
            # 超时后服务端的慢段仍在处理；放行后它完成
            gate.set()
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                st = self.svc.reservation_status(outcome.rid)
                if len(st.filled_ranges) >= 2:
                    break
                time.sleep(0.02)
            st = self.svc.reservation_status(outcome.rid)
            self.assertEqual(st.filled_ranges, [[0, 24], [24, 48]])
            # 补写剩余段（已填的幂等跳过）
            fill = client.fill_missing(outcome.rid, segments, timeout=5)
            self.assertFalse(fill.timed_out)
            self.assertEqual(self.svc.assemble(f["fid"]), b"".join(segments))
        finally:
            gate.set()
            client.close()

    # -- 取消 -----------------------------------------------------------

    def test_cancel_releases_only_undecided(self) -> None:
        f = self.svc.create_file()
        v = self.svc.reserve(f["fid"], [50, 50, 50])
        rid = v.rid
        self.svc.write_segment(rid, 0, b"a" * 50)
        result = self.svc.cancel_reservation(rid)
        self.assertEqual(result.released, [(50, 100), (100, 150)])
        self.assertEqual(result.retained_filled, [(0, 50)])
        # 幂等取消
        again = self.svc.cancel_reservation(rid)
        self.assertEqual(again.released, [])
        # 已释放段不可写
        with self.assertRaises(ReservationCanceledError):
            self.svc.write_segment(rid, 1, b"b" * 50)
        # 已填段数据完好
        self.assertEqual(self.svc.assemble(f["fid"], holes="zero")[:50], b"a" * 50)
        # error 导出遇到洞失败
        with self.assertRaises(Exception):
            self.svc.assemble(f["fid"], holes="error")

    # -- 读取边界语义 ---------------------------------------------------

    def test_reader_must_not_treat_pending_hole_as_eof(self) -> None:
        f = self.svc.create_file()
        v = self.svc.reserve(f["fid"], [100, 100, 100])
        rid = v.rid
        self.svc.write_segment(rid, 0, b"0" * 100)
        self.svc.write_segment(rid, 2, b"2" * 100)

        ordered = self.svc.read(f["fid"], mode="ordered")
        self.assertEqual(ordered.status, ReadStatus.PENDING)
        self.assertFalse(ordered.eof)
        self.assertEqual(ordered.data, b"0" * 100)
        self.assertEqual(ordered.blocked_at, 100)
        self.assertEqual(ordered.holes[0].kind, State.PENDING)

        sparse = self.svc.read(f["fid"], mode="sparse")
        self.assertEqual(sparse.status, ReadStatus.PENDING)
        self.assertFalse(sparse.eof)
        self.assertEqual([c.offset for c in sparse.chunks], [0, 200])
        self.assertEqual(sparse.data, b"0" * 100 + b"2" * 100)
        self.assertEqual([(h.start, h.end) for h in sparse.holes], [(100, 200)])

        # 带 length 的局部读取不碰洞 → complete
        part = self.svc.read(f["fid"], offset=0, length=50, mode="ordered")
        self.assertEqual(part.status, ReadStatus.COMPLETE)
        self.assertEqual(part.data, b"0" * 50)

        # 等待洞口被填：后台补段，wait 唤醒
        def fill() -> None:
            time.sleep(0.2)
            self.svc.write_segment(rid, 1, b"1" * 100)

        t = threading.Thread(target=fill, daemon=True)
        t.start()
        waited = self.svc.read(f["fid"], mode="ordered", wait=3.0)
        t.join()
        self.assertEqual(waited.data, b"0" * 100 + b"1" * 100 + b"2" * 100)
        self.assertEqual(waited.status, ReadStatus.OPEN_END)  # 未封存
        self.assertFalse(waited.eof)

        # 封存后才是真 EOF
        self.svc.seal_file(f["fid"])
        eof = self.svc.read(f["fid"], mode="ordered")
        self.assertEqual(eof.status, ReadStatus.EOF)
        self.assertTrue(eof.eof)

    def test_ordered_read_stops_at_decided_gap_sparse_skips(self) -> None:
        f = self.svc.create_file()
        v = self.svc.reserve(f["fid"], [40, 40, 40])
        rid = v.rid
        self.svc.write_segment(rid, 0, b"x" * 40)
        self.svc.write_segment(rid, 2, b"z" * 40)
        self.svc.cancel_reservation(rid)  # 中段释放

        ordered = self.svc.read(f["fid"], mode="ordered")
        self.assertEqual(ordered.status, ReadStatus.GAP)
        self.assertEqual(ordered.data, b"x" * 40)
        self.assertEqual(ordered.holes[0].kind, State.RELEASED)

        sparse = self.svc.read(f["fid"], mode="sparse")
        self.assertEqual(sparse.status, ReadStatus.GAP)
        self.assertEqual(sparse.data, b"x" * 40 + b"z" * 40)
        self.assertEqual([h.kind for h in sparse.holes], [State.RELEASED])

    def test_tail_follow_at_hwm_waits_for_new_data(self) -> None:
        f = self.svc.create_file()
        payload = b"tail-data!"  # 10 bytes
        self.assertEqual(len(payload), 10)

        def later() -> None:
            time.sleep(0.2)
            v = self.svc.reserve(f["fid"], [len(payload)])
            self.svc.write_segment(v.rid, 0, payload)

        t = threading.Thread(target=later, daemon=True)
        t.start()
        result = self.svc.read(f["fid"], offset=0, length=10, mode="ordered", wait=2.0)
        t.join()
        self.assertEqual(result.status, ReadStatus.COMPLETE)
        self.assertEqual(result.data, payload)

    # -- 导出真实文件 ---------------------------------------------------

    def test_export_materializes_real_file(self) -> None:
        f = self.svc.create_file("exp.bin")
        v = self.svc.reserve(f["fid"], [10, 10])
        self.svc.write_segment(v.rid, 0, b"hello-data")
        self.svc.cancel_reservation(v.rid)  # 第二段成为决定洞

        zero_path = self.root / "out-zero.bin"
        sparse_path = self.root / "out-sparse.bin"
        rz = self.svc.export(f["fid"], zero_path, holes="zero")
        rs = self.svc.export(f["fid"], sparse_path, holes="sparse")
        self.assertTrue(zero_path.is_file())
        self.assertEqual(rz.size, 20)
        self.assertEqual(zero_path.read_bytes(), b"hello-data" + b"\x00" * 10)
        self.assertEqual(rs.size, 20)
        # sparse 导出的洞不占磁盘块
        self.assertLessEqual(sparse_path.stat().st_blocks, zero_path.stat().st_blocks)
        with self.assertRaises(Exception):
            self.svc.export(f["fid"], self.root / "bad.bin", holes="error")

    # -- 并发：不同文件互不阻塞、同文件多段并发写正确 -------------------

    def test_concurrent_writes_across_files_and_segments(self) -> None:
        def workload(worker: int) -> tuple[str, bytes]:
            svc = self.svc
            info = svc.create_file(f"f{worker}")
            fid = info["fid"]
            nseg = 8
            lengths = [64] * nseg
            v = svc.reserve(fid, lengths)
            payloads = [bytes([(worker + i) & 0xFF]) * 64 for i in range(nseg)]
            order = list(range(nseg))
            order.reverse()  # 全部乱序
            for i in order:
                svc.write_segment(v.rid, i, payloads[i])
            assembled = svc.assemble(fid)
            expected = b"".join(payloads)
            assert assembled == expected
            return fid, expected

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(workload, range(16)))
        self.assertEqual(len(results), 16)
        files = self.svc.list_files()
        self.assertEqual(len(files), 16)
        for fid, expected in results:
            self.assertEqual(self.svc.assemble(fid), expected)


if __name__ == "__main__":
    unittest.main(verbosity=2)
