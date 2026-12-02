"""WAL 日志恢复与真实文件交付测试。"""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from smallfile.model import ReadStatus, State
from smallfile.service import FileService
from smallfile.wal import read_wal


class RecoveryTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = TemporaryDirectory()
        self.root = Path(self._tmp.name) / "store"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _build_state(self) -> tuple[str, str, str]:
        svc = FileService(self.root)
        try:
            f = svc.create_file("恢复测试.bin")
            fid = f["fid"]
            v1 = svc.reserve(fid, [12, 34, 56])
            rid1 = v1.rid
            svc.write_segment(rid1, 0, b"A" * 12)
            svc.write_segment(rid1, 2, b"C" * 56)  # 中段留 pending
            v2 = svc.reserve(fid, [10, 10])
            rid2 = v2.rid
            svc.write_segment(rid2, 0, b"0123456789")
            svc.cancel_reservation(rid2)  # 第二段释放
            svc.seal_file(fid)
            return fid, rid1, rid2
        finally:
            svc.close()

    def test_restart_replays_wal_and_restores_everything(self) -> None:
        fid, rid1, rid2 = self._build_state()

        # WAL 本身可被独立扫描且校验通过
        scan = read_wal(self.root / "wal.log")
        self.assertFalse(scan.had_torn_tail)
        types = [e["type"] for e in scan.events]
        self.assertIn("file_created", types)
        self.assertEqual(types.count("reserved"), 2)
        self.assertEqual(types.count("segment_filled"), 3)
        self.assertIn("canceled", types)
        self.assertIn("sealed", types)

        svc2 = FileService(self.root)
        try:
            rep = svc2.recovery_report()
            self.assertEqual(rep["files_recovered"], 1)
            self.assertEqual(rep["extents_filled"], 3)   # rid1 seg0/seg2 + rid2 seg0
            self.assertEqual(rep["extents_pending"], 1)  # rid1 seg1 (34)
            self.assertEqual(rep["extents_released"], 1)  # rid2 seg1 (10)

            info = svc2.file_status(fid)
            self.assertTrue(info["sealed"])
            self.assertEqual(info["hwm"], 12 + 34 + 56 + 10 + 10)

            st1 = svc2.reservation_status(rid1)
            self.assertEqual(st1.filled_ranges, [[0, 12], [46, 102]])
            self.assertEqual(st1.pending_ranges, [[12, 46]])

            st2 = svc2.reservation_status(rid2)
            self.assertEqual(st2.filled_ranges, [[102, 112]])
            self.assertEqual(st2.released_ranges, [[112, 122]])

            # 数据字节从真实 backing 文件恢复可读
            ordered = svc2.read(fid, mode="ordered")
            # 第一个洞是 pending [12,46) → ordered 停在 12，状态 pending
            self.assertEqual(ordered.status, ReadStatus.PENDING)
            self.assertEqual(ordered.data, b"A" * 12)

            sparse = svc2.read(fid, mode="sparse")
            self.assertEqual(sparse.status, ReadStatus.PENDING)
            self.assertEqual(
                sparse.data,
                b"A" * 12 + b"C" * 56 + b"0123456789",
            )
            kinds = [(h.start, h.end, h.kind) for h in sparse.holes]
            self.assertIn((12, 46, State.PENDING), kinds)
            self.assertIn((112, 122, State.RELEASED), kinds)

            # 恢复后可以继续幂等补写之前 pending 的段
            svc2.write_segment(rid1, 1, b"B" * 34)
            # 注意：ordered 会在 rid2 的 released 洞 [112,122) 处停止，
            # 所以 ordered 连续交付到 112；sparse/export 才能处理决定洞。
            ordered_after = svc2.read(fid, mode="ordered")
            self.assertEqual(ordered_after.status, ReadStatus.GAP)
            self.assertEqual(len(ordered_after.data), 112)
            exported = self.root / "recovered.bin"
            svc2.export(fid, exported, holes="zero")
            self.assertEqual(
                exported.read_bytes(),
                b"A" * 12 + b"B" * 34 + b"C" * 56 + b"0123456789" + b"\x00" * 10,
            )
        finally:
            svc2.close()

    def test_torn_wal_tail_is_truncated_and_prior_state_survives(self) -> None:
        fid, _rid1, _rid2 = self._build_state()
        wal_path = self.root / "wal.log"
        # 模拟崩溃：追加半条没有换行、JSON 不完整的事件
        with wal_path.open("ab") as fh:
            fh.write(b'{"v":1,"seq":999,"type":"reserved","data":{"rid":"r-torn",')
        self.assertTrue(read_wal(wal_path).had_torn_tail)

        svc = FileService(self.root)
        try:
            rep = svc.recovery_report()
            self.assertGreater(rep["torn_tail_bytes_truncated"], 0)
            self.assertIsNotNone(rep["torn_reason"])
            # 合法事件全部恢复，半条事件不生效
            self.assertEqual(rep["files_recovered"], 1)
            self.assertEqual(rep["extents_filled"], 3)
            # WAL 已被截断为合法前缀，再次打开扫描无撕裂
            scan = read_wal(wal_path)
            self.assertFalse(scan.had_torn_tail)
            self.assertNotIn("r-torn", json.dumps(scan.events))
            self.assertTrue(svc.file_status(fid)["sealed"])
        finally:
            svc.close()

    def test_backing_file_is_real_sparse_file(self) -> None:
        svc = FileService(self.root)
        try:
            f = svc.create_file("sparse.bin")
            v = svc.reserve(f["fid"], [4096, 4096])
            svc.write_segment(v.rid, 0, b"D" * 4096)
            # 第二段 pending：backing 文件逻辑长度 8192，但只有第一个块被分配
            backing = Path(svc.backing_path(f["fid"]))
            st = backing.stat()
            self.assertEqual(st.st_size, 8192)
            self.assertLess(st.st_blocks * 512, 8192 * 2)  # 稀疏洞不占块
            # 直接从磁盘文件读到已填字节
            with backing.open("rb") as fh:
                self.assertEqual(fh.read(4096), b"D" * 4096)
        finally:
            svc.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
