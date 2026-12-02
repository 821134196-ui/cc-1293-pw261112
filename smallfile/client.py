"""服务客户端：多段上传、超时查询、取消与断点补写。

典型时序（对应需求）::

    client = Client.connect_http("http://127.0.0.1:8765")
    outcome = client.upload(fid, [b"seg-0", b"seg-1", b"seg-2"], timeout=2.0)
    if outcome.timed_out:
        status = client.status(outcome.rid)      # 查询已填范围
        print(status["filled_ranges"])
    client.fill_missing(outcome.rid, segments)    # 幂等补写未填段
    client.cancel(outcome.rid)                    # 只释放未决定部分

超时语义：客户端在 ``timeout`` 预算内没拿到整组写完成的确认就返回
``timed_out``；**服务端的段写可能仍在进行**，因此随后必须用
:meth:`Client.status` 查询真实已填范围，而不是假设全部失败或全部成功。
"""

from __future__ import annotations

import base64
import concurrent.futures
import json
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Any, Optional, Protocol

from .model import TransportTimeout


class Transport(Protocol):
    def create_file(self, name: Optional[str] = None) -> dict[str, Any]: ...

    def reserve(self, fid: str, segments: list[int]) -> dict[str, Any]: ...

    def write_segment(
        self, rid: str, index: int, data: bytes, timeout: Optional[float] = None
    ) -> dict[str, Any]: ...

    def status(self, rid: str) -> dict[str, Any]: ...

    def cancel(self, rid: str) -> dict[str, Any]: ...

    def read(
        self,
        fid: str,
        offset: int = 0,
        length: Optional[int] = None,
        mode: str = "ordered",
        wait: float = 0.0,
    ) -> dict[str, Any]: ...

    def seal(self, fid: str) -> dict[str, Any]: ...


@dataclass
class UploadOutcome:
    """一次多段上传的结果（超时不是异常，而是一种可查询状态）。"""

    rid: str
    fid: str
    reservation: dict[str, Any]
    completed_indices: list[int] = field(default_factory=list)
    timed_out: bool = False
    status: Optional[dict[str, Any]] = None
    error: Optional[str] = None

    @property
    def ok(self) -> bool:
        return not self.timed_out and self.error is None

    def filled_ranges(self) -> list[list[int]]:
        if self.status:
            return self.status.get("filled_ranges", [])
        return self.reservation.get("filled_ranges", [])

    def pending_ranges(self) -> list[list[int]]:
        if self.status:
            return self.status.get("pending_ranges", [])
        return self.reservation.get("pending_ranges", [])

    def to_dict(self) -> dict[str, Any]:
        return {
            "rid": self.rid,
            "fid": self.fid,
            "ok": self.ok,
            "timed_out": self.timed_out,
            "completed_indices": self.completed_indices,
            "filled_ranges": self.filled_ranges(),
            "pending_ranges": self.pending_ranges(),
            "error": self.error,
        }


class InProcessTransport:
    """直接调用 :class:`~smallfile.service.FileService` 的传输层。"""

    def __init__(self, service: Any):
        self.service = service

    def create_file(self, name: Optional[str] = None) -> dict[str, Any]:
        return self.service.create_file(name=name).to_dict()

    def reserve(self, fid: str, segments: list[int]) -> dict[str, Any]:
        return self.service.reserve(fid, segments).to_dict()

    def write_segment(
        self, rid: str, index: int, data: bytes, timeout: Optional[float] = None
    ) -> dict[str, Any]:
        # 进程内调用本身不阻塞于网络；timeout 由 Client 的 future 预算统一执行。
        return self.service.write_segment(rid, index, data).to_dict()

    def status(self, rid: str) -> dict[str, Any]:
        return self.service.reservation_status(rid).to_dict()

    def cancel(self, rid: str) -> dict[str, Any]:
        return self.service.cancel_reservation(rid).to_dict()

    def read(
        self,
        fid: str,
        offset: int = 0,
        length: Optional[int] = None,
        mode: str = "ordered",
        wait: float = 0.0,
    ) -> dict[str, Any]:
        return self.service.read(fid, offset, length, mode=mode, wait=wait).to_dict()

    def seal(self, fid: str) -> dict[str, Any]:
        return self.service.seal_file(fid).to_dict()


class HttpTransport:
    """基于 stdlib ``urllib`` 的 HTTP/JSON 传输层；段体为原始字节。"""

    def __init__(self, base_url: str, default_timeout: float = 15.0):
        self.base_url = base_url.rstrip("/")
        self.default_timeout = default_timeout

    def _request(
        self,
        method: str,
        path: str,
        body: Optional[bytes] = None,
        headers: Optional[dict[str, str]] = None,
        timeout: Optional[float] = None,
        expect_json: bool = True,
    ) -> Any:
        url = f"{self.base_url}{path}"
        req = urllib.request.Request(url, data=body, method=method)
        req.add_header("Content-Type", "application/json")
        if headers:
            for k, v in headers.items():
                req.add_header(k, v)
        try:
            with urllib.request.urlopen(
                req, timeout=timeout if timeout is not None else self.default_timeout
            ) as resp:
                raw = resp.read()
                if not expect_json:
                    return raw
                if not raw:
                    return {}
                return json.loads(raw.decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", "replace")
            try:
                payload = json.loads(raw)
                message = payload.get("error", raw)
            except json.JSONDecodeError:
                message = raw
            if exc.code == 408:
                raise TransportTimeout(f"HTTP {exc.code}: {message}") from exc
            raise RuntimeError(f"HTTP {exc.code} {method} {path}: {message}") from exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            reason = getattr(exc, "reason", exc)
            if isinstance(reason, TimeoutError) or "timed out" in str(reason).lower():
                raise TransportTimeout(f"request timeout: {reason}") from exc
            raise RuntimeError(f"network error {method} {path}: {reason}") from exc

    def create_file(self, name: Optional[str] = None) -> dict[str, Any]:
        return self._request("POST", "/v1/files", json.dumps({"name": name}).encode())

    def reserve(self, fid: str, segments: list[int]) -> dict[str, Any]:
        return self._request(
            "POST", f"/v1/files/{fid}/reserve",
            json.dumps({"segments": segments}).encode(),
        )

    def write_segment(
        self, rid: str, index: int, data: bytes, timeout: Optional[float] = None
    ) -> dict[str, Any]:
        return self._request(
            "PUT", f"/v1/reservations/{rid}/segments/{index}",
            body=data,
            headers={"Content-Type": "application/octet-stream"},
            timeout=timeout,
        )

    def status(self, rid: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/reservations/{rid}")

    def cancel(self, rid: str) -> dict[str, Any]:
        return self._request("POST", f"/v1/reservations/{rid}/cancel", b"{}")

    def read(
        self,
        fid: str,
        offset: int = 0,
        length: Optional[int] = None,
        mode: str = "ordered",
        wait: float = 0.0,
    ) -> dict[str, Any]:
        qs = f"offset={offset}&mode={mode}&wait_ms={int(wait * 1000)}"
        if length is not None:
            qs += f"&length={length}"
        return self._request("GET", f"/v1/files/{fid}/read?{qs}")

    def seal(self, fid: str) -> dict[str, Any]:
        return self._request("POST", f"/v1/files/{fid}/seal", b"{}")

    def export(self, fid: str, holes: str = "zero") -> bytes:
        return self._request(
            "GET", f"/v1/files/{fid}/export?holes={holes}", expect_json=False
        )


class Client:
    """带统一超时预算与“超时即查询”流程的客户端。"""

    def __init__(self, transport: Transport, *, max_workers: int = 4):
        self.transport = transport
        self._pool = concurrent.futures.ThreadPoolExecutor(
            max_workers=max_workers, thread_name_prefix="sf-client"
        )

    @classmethod
    def connect_http(cls, base_url: str, *, timeout: float = 15.0) -> "Client":
        return cls(HttpTransport(base_url, default_timeout=timeout))

    @classmethod
    def inprocess(cls, service: Any) -> "Client":
        return cls(InProcessTransport(service))

    def close(self) -> None:
        self._pool.shutdown(wait=True)

    def __enter__(self) -> "Client":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # -- 基础透传 -------------------------------------------------------

    def create_file(self, name: Optional[str] = None) -> dict[str, Any]:
        return self.transport.create_file(name)

    def reserve(self, fid: str, segments: int | list[int]) -> dict[str, Any]:
        if isinstance(segments, int):
            segments = [segments]
        return self.transport.reserve(fid, segments)

    def write_segment(
        self, rid: str, index: int, data: bytes, timeout: Optional[float] = None
    ) -> dict[str, Any]:
        return self.transport.write_segment(rid, index, data, timeout)

    def status(self, rid: str) -> dict[str, Any]:
        return self.transport.status(rid)

    def cancel(self, rid: str) -> dict[str, Any]:
        return self.transport.cancel(rid)

    def read(self, fid: str, **kwargs: Any) -> dict[str, Any]:
        return self.transport.read(fid, **kwargs)

    def seal(self, fid: str) -> dict[str, Any]:
        return self.transport.seal(fid)

    # -- 高层流程 -------------------------------------------------------

    def upload(
        self,
        fid: Optional[str],
        segments: list[bytes],
        *,
        timeout: Optional[float] = None,
        name: Optional[str] = None,
        on_segment: Optional[Any] = None,
    ) -> UploadOutcome:
        """预留 + 逐段点式写入。

        ``fid`` 为 None 时先创建文件。``timeout`` 是整组上传的等待预算；
        超时后立即查询预留状态并返回 ``UploadOutcome(timed_out=True)``。
        """

        if not segments:
            raise ValueError("segments must not be empty")
        if fid is None:
            fid = self.transport.create_file(name=name)["fid"]

        lengths = [len(s) for s in segments]
        reservation = self.transport.reserve(fid, lengths)
        rid = reservation["rid"]

        deadline = None if timeout is None else _now() + timeout
        completed: list[int] = []

        for i, chunk in enumerate(segments):
            remaining = None if deadline is None else max(0.0, deadline - _now())
            if deadline is not None and remaining <= 0:
                status = self._safe_status(rid)
                return UploadOutcome(
                    rid=rid, fid=fid, reservation=reservation,
                    completed_indices=completed, timed_out=True, status=status,
                )
            try:
                self._write_with_budget(rid, i, chunk, remaining)
            except TransportTimeout as exc:
                status = self._safe_status(rid)
                return UploadOutcome(
                    rid=rid, fid=fid, reservation=reservation,
                    completed_indices=completed, timed_out=True,
                    status=status, error=str(exc),
                )
            completed.append(i)
            if on_segment is not None:
                on_segment(i, len(chunk))

        status = self._safe_status(rid)
        return UploadOutcome(
            rid=rid, fid=fid, reservation=reservation,
            completed_indices=completed, timed_out=False, status=status,
        )

    def fill_missing(
        self,
        rid: str,
        segments: list[bytes],
        *,
        timeout: Optional[float] = None,
    ) -> UploadOutcome:
        """按当前状态幂等补写所有尚未 filled 的段（已填段跳过）。"""

        status = self.transport.status(rid)
        fid = status["fid"]
        reservation = status
        pending_idx = {
            s["seg"] for s in status["segments"] if s["state"] == "pending"
        }
        released_idx = {
            s["seg"] for s in status["segments"] if s["state"] == "released"
        }
        completed: list[int] = [
            s["seg"] for s in status["segments"] if s["state"] == "filled"
        ]
        deadline = None if timeout is None else _now() + timeout

        for i, chunk in enumerate(segments):
            if i in completed:
                continue
            if i in released_idx:
                continue  # 已取消释放，不可再写
            remaining = None if deadline is None else max(0.0, deadline - _now())
            try:
                self._write_with_budget(rid, i, chunk, remaining)
            except TransportTimeout as exc:
                return UploadOutcome(
                    rid=rid, fid=fid, reservation=reservation,
                    completed_indices=completed, timed_out=True,
                    status=self._safe_status(rid), error=str(exc),
                )
            completed.append(i)

        return UploadOutcome(
            rid=rid, fid=fid, reservation=reservation,
            completed_indices=completed, timed_out=False,
            status=self._safe_status(rid),
        )

    def _write_with_budget(
        self, rid: str, index: int, data: bytes, remaining: Optional[float]
    ) -> None:
        """在工作线程中发起段写，并用客户端预算等待。

        超时后不取消底层任务：服务端可能仍在完成该段，这正是
        “超时可查询已填范围”的现实基础。
        """

        future = self._pool.submit(self.transport.write_segment, rid, index, data, remaining)
        if remaining is None:
            future.result()
            return
        try:
            future.result(timeout=remaining)
        except concurrent.futures.TimeoutError as exc:
            raise TransportTimeout(
                f"segment {index} write exceeded client budget {remaining:.3f}s"
            ) from exc

    def _safe_status(self, rid: str) -> dict[str, Any]:
        try:
            return self.transport.status(rid)
        except Exception as exc:  # 查询本身失败时返回最小信息，不掩盖超时
            return {"rid": rid, "status_query_error": str(exc)}


def _now() -> float:
    import time

    return time.monotonic()


class HttpClient(Client):
    """面向 HTTP 服务的便捷客户端：``HttpClient("http://host:port")``。"""

    def __init__(self, base_url: str, *, timeout: float = 15.0, max_workers: int = 4):
        super().__init__(HttpTransport(base_url, default_timeout=timeout), max_workers=max_workers)
        self.base_url = base_url.rstrip("/")


def b64encode(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")
