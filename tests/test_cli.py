"""CLI 端到端测试：通过子进程走 main.py，顺带验证跨进程持久化。"""

from __future__ import annotations

import json
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parent.parent
MAIN = ROOT / "main.py"


class CliParserTest(unittest.TestCase):
    """--root 放在子命令前后都必须生效（regression: argparse 同 dest 被
    子解析器默认值覆盖，曾导致 root 在子命令前时静默回退 ./sfdata）。"""

    def test_root_both_positions_and_suppress_default(self) -> None:
        from smallfile.cli import build_parser

        parser = build_parser()
        before = parser.parse_args(["--root", "/tmp/abs-root", "list"])
        self.assertEqual(before.root, "/tmp/abs-root")

        after = parser.parse_args(["list", "--root", "/tmp/abs-root"])
        self.assertEqual(after.root, "/tmp/abs-root")

        # 未显式给出时该 dest 不写入（SUPPRESS），由 main() 补默认值
        missing = parser.parse_args(["list"])
        self.assertFalse(hasattr(missing, "root"))


class CliEndToEndTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = TemporaryDirectory()
        self.root = Path(self._tmp.name) / "cli-store"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def run_cli(self, *args: str) -> subprocess.CompletedProcess:
        proc = subprocess.run(
            [sys.executable, str(MAIN), "--root", str(self.root), *args],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(
            proc.returncode, 0,
            f"CLI failed: {' '.join(args)}\nstdout={proc.stdout}\nstderr={proc.stderr}",
        )
        return proc

    def run_cli_root_after(self, *args: str) -> subprocess.CompletedProcess:
        proc = subprocess.run(
            [sys.executable, str(MAIN), *args, "--root", str(self.root)],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(
            proc.returncode, 0,
            f"CLI (root after) failed: {' '.join(args)}\n"
            f"stdout={proc.stdout}\nstderr={proc.stderr}",
        )
        return proc

    def test_root_directory_is_actually_used_in_both_positions(self) -> None:
        out = self.run_cli("create", "--name", "honored")
        fid = json.loads(out.stdout)["fid"]
        # 状态必须落在显式 --root 下，而不是 cwd 的 ./sfdata
        self.assertTrue((self.root / "wal.log").is_file())
        self.assertTrue((self.root / "data").is_dir())

        # root 放在子命令之后：list 能看到同一个文件
        out = self.run_cli_root_after("list")
        fids = [f["fid"] for f in json.loads(out.stdout)]
        self.assertIn(fid, fids)

        # recovery 放在子命令之后也读到同一条 file_created 事件
        out = self.run_cli_root_after("recovery")
        self.assertEqual(json.loads(out.stdout)["events_replayed"], 1)

    def test_cli_reserve_put_read_export_and_recovery(self) -> None:
        out = self.run_cli("create", "--name", "cli-file.txt")
        fid = json.loads(out.stdout)["fid"]
        self.assertTrue(fid.startswith("f_"))
        self.assertTrue((self.root / "wal.log").is_file())

        out = self.run_cli("reserve", fid, "--segments", "5,5")
        rv = json.loads(out.stdout)
        rid = rv["rid"]
        self.assertEqual([s["start"] for s in rv["segments"]], [0, 5])

        self.run_cli("put", rid, "0", "--data", "hello")
        self.run_cli("put", rid, "1", "--data", "world")

        out = self.run_cli("status", rid)
        st = json.loads(out.stdout)
        self.assertEqual(st["filled_ranges"], [[0, 5], [5, 10]])

        out = self.run_cli("read", fid, "--mode", "sparse")
        rd = json.loads(out.stdout)
        import base64

        data = b"".join(base64.b64decode(c["data_b64"]) for c in rd["chunks"])
        self.assertEqual(data, b"helloworld")

        out_path = self.root / "delivered.bin"
        self.run_cli("export", fid, "--out", str(out_path))
        self.assertTrue(out_path.is_file())
        self.assertEqual(out_path.read_bytes(), b"helloworld")

        # 新进程再次查询：状态来自 WAL 恢复
        out = self.run_cli("recovery")
        rep = json.loads(out.stdout)
        # 此刻 WAL 含：file_created + reserved + 2 个 segment_filled = 4 条
        self.assertEqual(rep["events_replayed"], 4)
        # 封存后再全量读 → 真 EOF（跨进程恢复后语义保持）
        self.run_cli("seal", fid)
        out = self.run_cli("read", fid, "--mode", "ordered")
        rd2 = json.loads(out.stdout)
        self.assertEqual(rd2["status"], "eof")
        self.assertTrue(rd2["eof"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
