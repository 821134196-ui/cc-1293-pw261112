"""端到端演示：逻辑预留 → 乱序点写 → 超时查询 → 取消释放 →
洞口读取语义 → 慢客户端隔离 → 崩溃恢复 → 真实文件导出 → 索引成本。

直接运行：``python3 examples/demo.py``（无需第三方依赖）。
"""

from __future__ import annotations

import json
import os
import socket
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from smallfile.client import Client, HttpClient, InProcessTransport  # noqa: E402
from smallfile.model import ReadStatus, State  # noqa: E402
from smallfile.service import FileService  # noqa: E402
from smallfile.server import serve_in_thread  # noqa: E402
from bench.compare_read_cost import render_text, run_benchmark  # noqa: E402


class BlockingTransport:
    """包装 InProcessTransport：让指定段的写在事件上阻塞，模拟慢请求。"""

    def __init__(self, inner: InProcessTransport, block_index: int, gate: threading.Event):
        self.inner = inner
        self.block_index = block_index
        self.gate = gate

    def __getattr__(self, name: str):
        return getattr(self.inner, name)

    def write_segment(self, rid, index, data, timeout=None):
        if index == self.block_index:
            self.gate.wait(timeout=15)
        return self.inner.write_segment(rid, index, data, timeout=timeout)


def section(title: str) -> None:
    print("\n" + "─" * 72)
    print(f"  {title}")
    print("─" * 72)


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="smallfile-demo-"))
    print(f"状态目录: {tmp}")

    # ------------------------------------------------------------------
    section("1. 创建文件并为 4 段字节拿到逻辑预留区间")
    service = FileService(tmp / "store")
    client = Client.inprocess(service)
    f = client.create_file("季度报告.bin")
    fid = f["fid"]
    segments = [b"AAAAAAAA", b"BBBBBBBBBB", b"CCCCCCCCCCCC", b"DDDDDDDDDDDDDD"]
    lengths = [len(s) for s in segments]
    # 客户端拿到的就是这组逻辑区间（多段共享一个预留，段各有坐标）
    reservation = service.reserve(fid, lengths)
    rid = reservation.rid
    print(f"file={fid} name={f['name']}  rid={rid}")
    for seg in reservation.segments:
        print(f"  segment {seg['seg']}: 逻辑区间 [{seg['start']:>4}, {seg['end']:>4}) "
              f"len={seg['length']} state={seg['state']}")
    assert [s["start"] for s in reservation.segments] == [0, 8, 18, 30]
    assert reservation.segments[-1]["end"] == 44

    # ------------------------------------------------------------------
    section("2. 多段写入：第 0 段成功后，第 1 段对应的慢请求超过客户端预算")
    gate = threading.Event()
    slow_client = Client(BlockingTransport(InProcessTransport(service), 1, gate))
    t0 = time.monotonic()
    # fill_missing 按当前状态逐段点式写入；timeout 是整组请求的等待预算
    outcome = slow_client.fill_missing(rid, segments, timeout=0.4)
    elapsed = time.monotonic() - t0
    print(f"写入(timeout=0.4s) 返回: timed_out={outcome.timed_out} "
          f"completed={outcome.completed_indices} 耗时={elapsed:.2f}s")
    assert outcome.timed_out
    assert outcome.completed_indices == [0]  # 第 0 段已完成；第 1 段阻塞

    section("3. 请求超时后查询已填范围（服务端仍在处理第 1 段）")
    status = outcome.status
    print("filled_ranges  =", status["filled_ranges"])
    print("pending_ranges =", status["pending_ranges"])
    assert status["filled_ranges"] == [[0, 8]]
    assert status["pending_ranges"][0] == [8, 18]

    print(">>> 放行慢段，服务端完成第 1 段；随后幂等补写第 2、3 段")
    gate.set()
    time.sleep(0.2)  # 等后台 worker 把第 1 段写完
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        st = client.status(rid)
        if len(st["filled_ranges"]) >= 2:
            break
        time.sleep(0.02)
    fill = slow_client.fill_missing(rid, segments, timeout=5)
    print("fill_missing completed =", fill.completed_indices, "timed_out=", fill.timed_out)
    assert not fill.timed_out
    final = client.status(rid)
    assert final["pending_ranges"] == []
    assert len(final["filled_ranges"]) == 4
    assert service.assemble(fid) == b"".join(segments)
    print("装配结果与原始多段字节完全一致 ✓")
    slow_client.close()
    client.close()

    # ------------------------------------------------------------------
    section("4. 读者不得把未决定洞口当成 EOF")
    f2 = service.create_file("带洞文件.txt")
    fid2 = f2["fid"]
    r2 = service.reserve(fid2, [100, 100, 100])
    rid2 = r2.rid
    service.write_segment(rid2, 0, b"a" * 100)
    service.write_segment(rid2, 2, b"c" * 100)  # 越过中间 pending 洞写后面
    # 第 1 段保持 pending

    ordered = service.read(fid2, mode="ordered")
    print(f"[ordered] status={ordered.status.value} eof={ordered.eof} "
          f"next_offset={ordered.next_offset} chunks={[(c.offset, len(c.data)) for c in ordered.chunks]}")
    print(f"          holes={[h.to_dict() for h in ordered.holes]}")
    assert ordered.status is ReadStatus.PENDING
    assert ordered.eof is False
    assert ordered.data == b"a" * 100  # 有序流在洞口前停止，绝不越过

    sparse = service.read(fid2, mode="sparse")
    print(f"[sparse ] status={sparse.status.value} eof={sparse.eof}")
    print(f"          chunks={[(c.offset, len(c.data)) for c in sparse.chunks]}")
    print(f"          holes ={[h.to_dict() for h in sparse.holes]}")
    assert sparse.status is ReadStatus.PENDING
    assert [c.offset for c in sparse.chunks] == [0, 200]  # 绕洞拿到第 2 段
    assert sparse.holes[0].kind is State.PENDING

    print(">>> 后台 0.3s 后填好洞口，ordered 读带 wait 应被唤醒并读全")
    def fill_hole() -> None:
        time.sleep(0.3)
        service.write_segment(rid2, 1, b"b" * 100)
    threading.Thread(target=fill_hole, daemon=True).start()
    waited = service.read(fid2, mode="ordered", wait=3.0)
    print(f"[ordered+wait] status={waited.status.value} bytes={len(waited.data)} eof={waited.eof}")
    assert waited.data == b"a" * 100 + b"b" * 100 + b"c" * 100
    # 全部填完但文件尚未封存：状态是 open_end（不是 EOF）
    assert waited.status is ReadStatus.OPEN_END
    assert waited.eof is False
    service.seal_file(fid2)
    eof_read = service.read(fid2, mode="ordered")
    print(f"[seal后] status={eof_read.status.value} eof={eof_read.eof}")
    assert eof_read.eof is True

    # ------------------------------------------------------------------
    section("5. 取消只能释放未决定部分（已填保留）")
    f3 = service.create_file("取消演示.bin")
    fid3 = f3["fid"]
    r3 = service.reserve(fid3, [50, 50, 50])
    rid3 = r3.rid
    service.write_segment(rid3, 0, b"0" * 50)
    cancel = service.cancel_reservation(rid3)
    print("released       =", cancel.released)
    print("retained_filled=", cancel.retained_filled)
    assert cancel.released == [(50, 100), (100, 150)]
    assert cancel.retained_filled == [(0, 50)]
    try:
        service.write_segment(rid3, 1, b"x" * 50)
        raise AssertionError("向已释放段写入应当失败")
    except Exception as exc:
        print(f"向已释放段写入被拒绝: {type(exc).__name__}")

    o3 = service.read(fid3, mode="ordered")
    s3 = service.read(fid3, mode="sparse")
    print(f"ordered: status={o3.status.value} data_len={len(o3.data)} holes={[h.kind.value for h in o3.holes]}")
    print(f"sparse : status={s3.status.value} chunks={[c.offset for c in s3.chunks]} "
          f"holes={[(h.start, h.end, h.kind.value) for h in s3.holes]}")
    assert o3.status.value == "gap" and o3.data == b"0" * 50
    assert s3.data == b"0" * 50 and len(s3.holes) == 2

    # ------------------------------------------------------------------
    section("6. 慢客户端不能堵住无关文件（真实 HTTP + 慢 socket）")
    http_root = tmp / "http-store"
    httpd, http_service, _thread = serve_in_thread(http_root, host="127.0.0.1", port=0)
    port = httpd.server_address[1]
    try:
        hc = HttpClient(f"http://127.0.0.1:{port}", timeout=5)
        fa = hc.create_file("slow-A")
        ra = hc.reserve(fa["fid"], [1000])

        sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        headers = (
            f"PUT /v1/reservations/{ra['rid']}/segments/0 HTTP/1.1\r\n"
            "Host: 127.0.0.1\r\nContent-Type: application/octet-stream\r\n"
            "Content-Length: 1000\r\n\r\n"
        ).encode()
        sock.sendall(headers + b"z" * 10)  # 只发 10/1000 字节，随后慢下来
        time.sleep(0.3)

        t0 = time.monotonic()
        fb = hc.create_file("fast-B")
        ob = hc.upload(fb["fid"], [b"quick-" + bytes([i]) * 20 for i in range(3)], timeout=5)
        fast_elapsed = time.monotonic() - t0
        print(f"慢客户端 A 卡住期间，文件 B 完成完整上传: ok={ob.ok} 耗时={fast_elapsed:.3f}s")
        assert ob.ok and fast_elapsed < 3.0

        # 补完慢请求并读取响应
        sock.sendall(b"z" * 990)
        sock.settimeout(5)
        resp = b""
        while b"\r\n\r\n" not in resp:
            chunk = sock.recv(4096)
            if not chunk:
                break
            resp += chunk
        print("慢请求最终响应含 ack:", b'"crc32"' in resp)
        sock.close()

        # HTTP 读取边界语义（B 的三段全部填完但未封存 → open_end，不是 EOF）
        rd = hc.read(fb["fid"], mode="ordered")
        print("HTTP read B status =", rd["status"], "chunks =", len(rd["chunks"]),
              "eof =", rd["eof"])
    finally:
        httpd.shutdown()
        httpd.server_close()
        http_service.close()

    # ------------------------------------------------------------------
    section("7. 真实文件交付 + 日志恢复（重启进程内服务）")
    export_zero = tmp / "export-zero.bin"
    export_sparse = tmp / "export-sparse.bin"
    rz = service.export(fid3, export_zero, holes="zero")
    rs = service.export(fid3, export_sparse, holes="sparse")
    print(f"zero 导出: {export_zero} size={export_zero.stat().st_size} "
          f"blocks={export_zero.stat().st_blocks}")
    print(f"sparse 导出: {export_sparse} size={export_sparse.stat().st_size} "
          f"blocks={export_sparse.stat().st_blocks}（稀疏洞不占块）")
    assert export_zero.read_bytes() == b"0" * 50 + b"\x00" * 100
    assert export_sparse.stat().st_size == 150
    assert export_sparse.stat().st_blocks <= export_zero.stat().st_blocks
    backing = service.backing_path(fid2)
    print(f"服务 backing 真实文件: {backing} size={backing.stat().st_size}")

    # 关闭前统计当前内存中的真实状态（recovery_report 只是启动恢复快照）
    before_counts = {"filled": 0, "pending": 0, "released": 0}
    for fi in service.list_files():
        for e in service.file_status(fi["fid"])["extents"]:
            before_counts[e["state"]] += 1
    print("关闭前段状态计数:", before_counts)
    service.close()

    service2 = FileService(tmp / "store")
    rec = service2.recovery_report()
    print("恢复报告:", json.dumps(rec, ensure_ascii=False))
    assert rec["files_recovered"] >= 3
    assert rec["extents_filled"] == before_counts["filled"]
    assert rec["extents_pending"] == before_counts["pending"]
    assert rec["extents_released"] == before_counts["released"]
    # 恢复后数据与状态仍可读
    again = service2.read(fid2, mode="ordered")
    assert again.data == b"a" * 100 + b"b" * 100 + b"c" * 100
    st = service2.reservation_status(rid3)
    assert st.released_ranges == [[50, 100], [100, 150]]
    assert st.filled_ranges == [[0, 50]]
    print("重启后预留状态、段数据、取消记录全部恢复 ✓")
    service2.close()

    # 撕裂 WAL 尾恢复
    wal = tmp / "store" / "wal.log"
    with wal.open("ab") as fh:
        fh.write(b'{"v":1,"seq":999,"type":"reserved","data":{"rid":"torn"')  # 无换行的半行
    service3 = FileService(tmp / "store")
    rec3 = service3.recovery_report()
    print("撕裂尾恢复: truncated_bytes =", rec3["torn_tail_bytes_truncated"],
          "reason =", rec3["torn_reason"])
    assert rec3["torn_tail_bytes_truncated"] > 0
    # 半条事件没有生效：文件与预留数量与恢复前一致
    assert len(service3.list_files()) == rec["files_recovered"]
    service3.close()

    # ------------------------------------------------------------------
    section("8. 两种索引读取成本对比（小规模快速版，完整基准见 bench/）")
    bench_report = run_benchmark(n=800, seg_len=4096)
    print(render_text(bench_report))

    print("\n" + "=" * 72)
    print("  DEMO OK：全部语义验证通过。完整基准：python3 bench/compare_read_cost.py")
    print("=" * 72)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
