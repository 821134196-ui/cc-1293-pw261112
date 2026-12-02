"""HTTP 服务集成测试：真实 socket、慢客户端隔离、线上超时查询。"""

from __future__ import annotations

import json
import socket
import sys
import threading
import time
import unittest
import urllib.request
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from smallfile.client import Client, HttpClient
from smallfile.server import serve_in_thread


class HttpWorkflowTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = TemporaryDirectory()
        self.root = Path(self._tmp.name) / "store"
        self.httpd, self.service, self.thread = serve_in_thread(
            self.root, host="127.0.0.1", port=0
        )
        self.port = self.httpd.server_address[1]
        self.base = f"http://127.0.0.1:{self.port}"
        self.client = Client.connect_http(self.base, timeout=5)

    def tearDown(self) -> None:
        self.client.close()
        self.httpd.shutdown()
        self.httpd.server_close()
        self.service.close()
        self._tmp.cleanup()

    def _get_json(self, path: str) -> dict:
        with urllib.request.urlopen(self.base + path, timeout=5) as resp:
            return json.loads(resp.read().decode())

    def test_health_and_full_workflow_over_http(self) -> None:
        self.assertEqual(self._get_json("/healthz")["ok"], True)
        info = self.client.create_file("http-demo")
        fid = info["fid"]
        outcome = self.client.upload(
            fid, [b"http-seg-0", b"http-seg-1"], timeout=5
        )
        self.assertTrue(outcome.ok, outcome.error)
        self.assertEqual(outcome.completed_indices, [0, 1])

        status = self.client.status(outcome.rid)
        self.assertEqual(status["filled_ranges"], [[0, 10], [10, 20]])

        ordered = self.client.read(fid, mode="ordered")
        self.assertEqual(ordered["status"], "open_end")  # 全部已填但未封存
        self.assertFalse(ordered["eof"])  # 未封存，绝不是 EOF
        import base64

        data = b"".join(base64.b64decode(c["data_b64"]) for c in ordered["chunks"])
        self.assertEqual(data, b"http-seg-0http-seg-1")

        self.client.seal(fid)
        eof = self.client.read(fid, mode="ordered")
        self.assertEqual(eof["status"], "eof")
        self.assertTrue(eof["eof"])

        # 原始字节读取 + 边界响应头
        req = urllib.request.Request(self.base + f"/v1/files/{fid}/read?mode=ordered&raw=1")
        with urllib.request.urlopen(req, timeout=5) as resp:
            body = resp.read()
            self.assertEqual(body, b"http-seg-0http-seg-1")
            self.assertEqual(resp.headers["X-Read-Status"], "eof")
            self.assertEqual(resp.headers["X-EOF"], "1")

        # 导出端点返回真实文件字节
        with urllib.request.urlopen(
            self.base + f"/v1/files/{fid}/export?holes=zero", timeout=5
        ) as resp:
            exported = resp.read()
        self.assertEqual(exported, b"http-seg-0http-seg-1")

    def test_http_error_codes(self) -> None:
        with self.assertRaises(RuntimeError) as cm:
            self.client.status("r-does-not-exist")
        self.assertIn("HTTP 404", str(cm.exception))

        info = self.client.create_file()
        self.client.seal(info["fid"])
        with self.assertRaises(RuntimeError) as cm2:
            self.client.transport.reserve(info["fid"], [10])
        self.assertIn("HTTP 409", str(cm2.exception))

    def test_slow_client_on_one_file_does_not_block_another(self) -> None:
        # 文件 A：一个只发了 10/1000 字节就卡住的慢 PUT 连接
        fa = self.client.create_file("slow-A")
        ra = self.client.transport.reserve(fa["fid"], [1000])
        sock = socket.create_connection(("127.0.0.1", self.port), timeout=5)
        try:
            headers = (
                f"PUT /v1/reservations/{ra['rid']}/segments/0 HTTP/1.1\r\n"
                "Host: 127.0.0.1\r\nContent-Type: application/octet-stream\r\n"
                "Content-Length: 1000\r\n\r\n"
            ).encode()
            sock.sendall(headers + b"z" * 10)
            time.sleep(0.4)  # 慢客户端占着连接/处理器

            # 文件 B 的完整工作流必须快速完成
            t0 = time.monotonic()
            fb = self.client.create_file("fast-B")
            outcome = self.client.upload(
                fb["fid"], [b"fast-" + bytes([i]) * 30 for i in range(4)], timeout=5
            )
            elapsed = time.monotonic() - t0
            self.assertTrue(outcome.ok, outcome.error)
            self.assertLess(elapsed, 3.0, f"fast file blocked by slow client: {elapsed:.2f}s")

            # 读完 B 的状态确认数据正确（未封存的全量读 → open_end）
            rd = self.client.read(fb["fid"], mode="sparse")
            self.assertEqual(rd["status"], "open_end")

            # 放行慢客户端 A：发完剩余字节并读取 ack
            sock.sendall(b"z" * 990)
            sock.settimeout(5)
            resp = b""
            while b"\r\n\r\n" not in resp:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                resp += chunk
            self.assertIn(b'"crc32"', resp)
        finally:
            sock.close()

        # 慢文件 A 最终也落盘成功（隔离不意味着丢请求）
        st = self.client.status(ra["rid"])
        self.assertEqual(st["filled_ranges"], [[0, 1000]])


class FakeSlowUpstream:
    """最小假服务器：reserve/status 正常应答，段 PUT 故意挂起。"""

    def __init__(self) -> None:
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.bind(("127.0.0.1", 0))
        self.port = self.sock.getsockname()[1]
        self.sock.listen(8)
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self._accept_loop, daemon=True)
        self.thread.start()

    def _accept_loop(self) -> None:
        self.sock.settimeout(0.2)
        while not self.stop.is_set():
            try:
                conn, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle, args=(conn,), daemon=True).start()

    def _handle(self, conn: socket.socket) -> None:
        conn.settimeout(5)
        try:
            data = b""
            while b"\r\n\r\n" not in data:
                chunk = conn.recv(4096)
                if not chunk:
                    return
                data += chunk
            request_line = data.split(b"\r\n", 1)[0].decode()
            method, path, _ = request_line.split(" ")
            if method == "POST" and path.endswith("/reserve"):
                body = json.dumps({
                    "rid": "r-fake", "fid": "f-fake", "base": 0, "end": 100,
                    "total_length": 100, "canceled": False, "created_at": 0,
                    "segments": [{"seg": 0, "start": 0, "end": 100, "length": 100,
                                  "state": "pending", "rid": "r-fake"}],
                    "filled_ranges": [], "pending_ranges": [[0, 100]], "released_ranges": [],
                }).encode()
                conn.sendall(b"HTTP/1.1 201 Created\r\nContent-Type: application/json\r\n"
                             + f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
                             + body)
            elif method == "GET" and path.startswith("/v1/reservations/r-fake"):
                body = json.dumps({
                    "rid": "r-fake", "fid": "f-fake",
                    "segments": [{"seg": 0, "start": 0, "end": 100, "length": 100,
                                  "state": "pending"}],
                    "filled_ranges": [[0, 50]],
                    "pending_ranges": [[50, 100]],
                    "released_ranges": [],
                }).encode()
                conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                             + f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
                             + body)
            elif method == "PUT":
                time.sleep(3.0)  # 服务端迟迟不响应
            else:
                body = b"{}"
                conn.sendall(b"HTTP/1.1 404 Not Found\r\nContent-Length: 2\r\n\r\n{}")
        except OSError:
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def close(self) -> None:
        self.stop.set()
        try:
            self.sock.close()
        except OSError:
            pass


class ClientTimeoutOverWireTest(unittest.TestCase):
    def test_client_timeout_then_query_filled_ranges(self) -> None:
        fake = FakeSlowUpstream()
        client = Client.connect_http(f"http://127.0.0.1:{fake.port}", timeout=10)
        try:
            # fid 直接给出，跳过 create_file；upload 先 reserve（假服务器应答）
            outcome = client.upload("f-fake", [b"x" * 100], timeout=0.4)
            self.assertTrue(outcome.timed_out)
            self.assertEqual(outcome.rid, "r-fake")
            # 超时后查询到服务端视角的部分已填范围
            self.assertEqual(outcome.filled_ranges(), [[0, 50]])
            self.assertEqual(outcome.pending_ranges(), [[50, 100]])
        finally:
            client.close()
            fake.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
