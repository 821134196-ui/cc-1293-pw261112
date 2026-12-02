"""基于标准库 ``http.server`` 的多线程 HTTP 服务。

每个连接一个线程（``ThreadingHTTPServer`` + ``daemon_threads``），慢客户端
卡在请求体读取时只占用自己的线程；文件级锁保证同文件操作串行，不同文件
完全并行。

API 一览（JSON 除段写入外）::

    GET  /healthz
    GET  /v1/files                         列出文件
    POST /v1/files            {"name"?}    创建文件
    GET  /v1/files/<fid>/status            完整区间/段状态
    POST /v1/files/<fid>/reserve {"segments":[len,...]}  预留逻辑区间
    POST /v1/files/<fid>/seal              封存（之后才有真 EOF）
    GET  /v1/files/<fid>/read?offset=&length=&mode=ordered|sparse&wait_ms=
         加 ?raw=1 或 Accept: application/octet-stream 返回原始字节，
         边界语义放在 X-Read-Status / X-Holes 响应头
    GET  /v1/files/<fid>/export?holes=zero|sparse|error   下载装配好的真实文件
    GET  /v1/reservations/<rid>            查询已填/待决/释放范围
    POST /v1/reservations/<rid>/cancel      取消（只释放未决定段）
    PUT  /v1/reservations/<rid>/segments/<i>  原始字节段体（点式投递，幂等）
"""

from __future__ import annotations

import base64
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Optional
from urllib.parse import parse_qs, urlparse

from .model import BadRequestError, ServiceError
from .service import FileService


def _b64_json(obj: Any) -> str:
    return base64.b64encode(json.dumps(obj, separators=(",", ":")).encode("utf-8")).decode("ascii")


def make_handler(service: FileService, *, verbose: bool = False) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        server_version = "smallfile/1.0"
        protocol_version = "HTTP/1.1"

        # -- 基础工具 ----------------------------------------------------

        def log_message(self, fmt: str, *args: object) -> None:  # noqa: A003
            if verbose:
                super().log_message(fmt, *args)

        def _send_json(self, status: int, payload: Any, *, headers: Optional[dict[str, str]] = None) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            if headers:
                for k, v in headers.items():
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def _send_bytes(
            self, status: int, body: bytes, *, content_type: str = "application/octet-stream",
            headers: Optional[dict[str, str]] = None,
        ) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            if headers:
                for k, v in headers.items():
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def _read_json_body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", 0) or 0)
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            try:
                payload = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError as exc:
                raise BadRequestError(f"invalid JSON body: {exc}") from exc
            if not isinstance(payload, dict):
                raise BadRequestError("JSON body must be an object")
            return payload

        def _read_raw_body(self) -> bytes:
            length = int(self.headers.get("Content-Length", 0) or 0)
            if length <= 0:
                return b""
            return self.rfile.read(length)

        def _qs(self) -> dict[str, str]:
            parsed = urlparse(self.path)
            q = parse_qs(parsed.query)
            return {k: v[0] for k, v in q.items()}

        def _path(self) -> str:
            return urlparse(self.path).path.rstrip("/") or "/"

        # -- 路由 --------------------------------------------------------

        def do_GET(self) -> None:  # noqa: N802
            self._dispatch("GET")

        def do_POST(self) -> None:  # noqa: N802
            self._dispatch("POST")

        def do_PUT(self) -> None:  # noqa: N802
            self._dispatch("PUT")

        def _dispatch(self, method: str) -> None:
            try:
                path = self._path()
                parts = [p for p in path.split("/") if p]
                # parts 形如 ["v1","files",fid,...]
                if path == "/healthz":
                    self._send_json(200, {"ok": True, "service": "smallfile"})
                    return
                if path == "/" or path == "/v1":
                    self._send_json(200, {
                        "service": "smallfile",
                        "endpoints": [
                            "GET /healthz", "GET /v1/files", "POST /v1/files",
                            "POST /v1/files/{fid}/reserve", "POST /v1/files/{fid}/seal",
                            "GET /v1/files/{fid}/status", "GET /v1/files/{fid}/read",
                            "GET /v1/files/{fid}/export",
                            "GET /v1/reservations/{rid}", "POST /v1/reservations/{rid}/cancel",
                            "PUT /v1/reservations/{rid}/segments/{i}",
                        ],
                    })
                    return

                if len(parts) >= 2 and parts[0] == "v1":
                    if parts[1] == "files":
                        self._route_files(method, parts[2:])
                        return
                    if parts[1] == "reservations":
                        self._route_reservations(method, parts[2:])
                        return

                self._send_json(404, {"error": f"unknown route: {method} {path}"})
            except ServiceError as exc:
                self._send_json(exc.http_status, {"error": str(exc), "type": type(exc).__name__})
            except Exception as exc:  # 服务端兜底：不让单个连接拖垮进程
                if verbose:
                    import traceback
                    traceback.print_exc()
                self._send_json(500, {"error": f"internal error: {exc}", "type": type(exc).__name__})

        # -- /v1/files ---------------------------------------------------

        def _route_files(self, method: str, rest: list[str]) -> None:
            # /v1/files
            if not rest:
                if method == "GET":
                    self._send_json(200, {"files": [f.to_dict() for f in service.list_files()]})
                    return
                if method == "POST":
                    body = self._read_json_body()
                    info = service.create_file(name=body.get("name"))
                    self._send_json(201, info.to_dict())
                    return
                self._method_not_allowed()
                return

            fid = rest[0]

            # /v1/files/<fid>
            if len(rest) == 1:
                if method == "GET":
                    self._send_json(200, service.file_status(fid))
                    return
                self._method_not_allowed()
                return

            action = rest[1]
            if action == "reserve" and method == "POST":
                body = self._read_json_body()
                segs = body.get("segments", body.get("length"))
                if segs is None:
                    raise BadRequestError(
                        "body must contain 'segments' (list[int]) or 'length' (int)"
                    )
                view = service.reserve(fid, segs)
                self._send_json(201, view.to_dict())
                return

            if action == "seal" and method == "POST":
                self._read_json_body()
                self._send_json(200, service.seal_file(fid).to_dict())
                return

            if action == "status" and method == "GET":
                self._send_json(200, service.file_status(fid))
                return

            if action == "read" and method == "GET":
                self._handle_read(fid)
                return

            if action == "export" and method == "GET":
                self._handle_export(fid)
                return

            self._send_json(404, {"error": f"unknown files action: {action}"})

        def _handle_read(self, fid: str) -> None:
            q = self._qs()
            offset = int(q.get("offset", "0"))
            length = int(q["length"]) if q.get("length") else None
            mode = q.get("mode", "ordered")
            wait_ms = int(q.get("wait_ms", "0"))
            result = service.read(
                fid, offset=offset, length=length, mode=mode, wait=wait_ms / 1000.0
            )
            wants_raw = q.get("raw") == "1" or "application/octet-stream" in (
                self.headers.get("Accept", "")
            )
            if not wants_raw:
                self._send_json(200, result.to_dict())
                return

            headers = {
                "X-Read-Status": result.status.value,
                "X-Read-Mode": result.mode,
                "X-EOF": "1" if result.eof else "0",
                "X-Next-Offset": str(result.next_offset),
                "X-HWM": str(result.hwm),
                "X-Holes": _b64_json([h.to_dict() for h in result.holes]),
            }
            if result.blocked_at is not None:
                headers["X-Blocked-At"] = str(result.blocked_at)
            self._send_bytes(200, result.data, headers=headers)

        def _handle_export(self, fid: str) -> None:
            q = self._qs()
            holes = q.get("holes", "zero")
            data = service.assemble(fid, holes=holes)
            info = service.file_status(fid)
            headers = {
                "Content-Disposition": f'attachment; filename="{info["name"]}.export.bin"',
                "X-File-Id": fid,
                "X-HWM": str(info["hwm"]),
                "X-Sealed": "1" if info["sealed"] else "0",
                "X-Holes-Mode": holes,
            }
            self._send_bytes(200, data, headers=headers)

        # -- /v1/reservations --------------------------------------------

        def _route_reservations(self, method: str, rest: list[str]) -> None:
            if not rest:
                self._send_json(404, {"error": "reservation id required"})
                return
            rid = rest[0]

            if len(rest) == 1:
                if method == "GET":
                    self._send_json(200, service.reservation_status(rid).to_dict())
                    return
                self._method_not_allowed()
                return

            action = rest[1]
            if action == "cancel" and method == "POST" and len(rest) == 2:
                self._read_json_body()
                self._send_json(200, service.cancel_reservation(rid).to_dict())
                return

            if action == "segments" and method == "PUT" and len(rest) == 3:
                try:
                    index = int(rest[2])
                except ValueError as exc:
                    raise BadRequestError("segment index must be an integer") from exc
                data = self._read_raw_body()
                q = self._qs()
                crc = int(q["crc"]) if q.get("crc") else None
                ack = service.write_segment(rid, index, data, expected_crc32=crc)
                self._send_json(200, ack.to_dict())
                return

            self._send_json(404, {"error": f"unknown reservations route: {self.path}"})

        def _method_not_allowed(self) -> None:
            self.send_response(405)
            self.send_header("Allow", "GET, POST, PUT")
            self.send_header("Content-Length", "0")
            self.end_headers()

    return Handler


class SmallFileHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, host: str, port: int, service: FileService, *, verbose: bool = False):
        handler = make_handler(service, verbose=verbose)
        super().__init__((host, port), handler)
        self.service = service

    def handle_error(self, request: Any, client_address: Any) -> None:
        # 慢客户端/裸 socket 场景下对端可能在读完响应前关闭连接，工作线程
        # 随后在读写上收到 ConnectionResetError/BrokenPipeError。这是预期的
        # 断连噪声（请求本身已被处理或本就是压测手法），不打印堆栈；
        # 其他异常仍交给 socketserver 默认处理（输出 traceback）。
        import sys

        exc = sys.exc_info()[1]
        if isinstance(exc, (ConnectionResetError, BrokenPipeError)):
            return
        super().handle_error(request, client_address)


def serve(
    root: str | Path,
    host: str = "127.0.0.1",
    port: int = 8765,
    *,
    verbose: bool = False,
) -> SmallFileHTTPServer:
    """构建服务并开始监听（阻塞当前线程，直到 ``serve_forever`` 被打断）。"""

    service = FileService(root)
    httpd = SmallFileHTTPServer(host, port, service, verbose=verbose)
    if verbose:
        print(f"[smallfile] root={Path(root).resolve()} listening on http://{host}:{port}")
        print(f"[smallfile] recovery={service.recovery_report()}")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
        service.close()
    return httpd


def serve_in_thread(
    root: str | Path, host: str = "127.0.0.1", port: int = 0, *, verbose: bool = False
) -> tuple[SmallFileHTTPServer, FileService, threading.Thread]:
    """测试/演示用：在后台线程启动服务，返回 ``(httpd, service, thread)``。"""

    service = FileService(root)
    httpd = SmallFileHTTPServer(host, port, service, verbose=verbose)
    thread = threading.Thread(target=httpd.serve_forever, name="smallfile-http", daemon=True)
    thread.start()
    return httpd, service, thread
