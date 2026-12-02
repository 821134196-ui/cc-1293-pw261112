"""命令行入口：``python -m smallfile.cli <command>`` 或 ``python main.py ...``。

所有数据命令直接操作 ``--root`` 状态目录（与 HTTP 服务共用同一套持久化），
因此可以用 CLI 演示预留/写段/查询/取消/读取/导出/恢复，也可以用
``serve`` 启动网络服务后用 ``smallfile.client`` 或 curl 访问。
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Optional

from .model import ServiceError
from .service import FileService


def _print_json(obj: Any) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2))


def _read_bytes_arg(args: argparse.Namespace) -> bytes:
    if args.data is not None:
        return args.data.encode("utf-8")
    if args.infile is not None:
        if args.infile == "-":
            return sys.stdin.buffer.read()
        return Path(args.infile).read_bytes()
    # 没有指定输入时从标准输入读（管道场景）。
    return sys.stdin.buffer.read()


def build_parser() -> argparse.ArgumentParser:
    # 公共选项：主解析器与每个子命令都挂同一个 parent，因此
    # `main.py --root R serve` 与 `main.py serve --root R` 都可用。
    # 关键：default 必须是 SUPPRESS。argparse 的子解析器会在独立 namespace
    # 上填默认值，再把结果合并回主 namespace；若这里用普通默认值 "./sfdata"，
    # 放在子命令**之前**的 `--root R` 会在合并时被子解析器的默认值覆盖，
    # 静默回到 ./sfdata。SUPPRESS 让未显式给出的 dest 不写入 namespace，
    # 由 main() 在解析后统一补默认值。
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--root",
        default=argparse.SUPPRESS,
        help="状态根目录（默认 ./sfdata）；放在子命令前后均可",
    )

    p = argparse.ArgumentParser(
        prog="smallfile",
        description="可追加小文件服务：逻辑预留区间 + 点式投递 + 有洞索引 + WAL 恢复",
        parents=[common],
    )
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("serve", parents=[common], help="启动 HTTP 服务")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8765)
    s.add_argument("--verbose", action="store_true")

    c = sub.add_parser("create", parents=[common], help="创建逻辑文件")
    c.add_argument("--name", default=None)
    c.add_argument("--fid", default=None)

    sub.add_parser("list", parents=[common], help="列出文件")

    r = sub.add_parser("reserve", parents=[common], help="为多段字节分配逻辑预留区间")
    r.add_argument("fid")
    r.add_argument("--length", type=int, default=None, help="单段长度")
    r.add_argument("--segments", default=None, help="逗号分隔的各段长度，如 100,200,300")
    r.add_argument("--rid", default=None)

    w = sub.add_parser("put", parents=[common], help="写入某预留的第 i 段（原始字节）")
    w.add_argument("rid")
    w.add_argument("index", type=int)
    w.add_argument("--infile", default=None, help="段字节文件；- 表示 stdin")
    w.add_argument("--data", default=None, help="直接给 UTF-8 文本（测试用）")
    w.add_argument("--crc", type=int, default=None)

    st = sub.add_parser("status", parents=[common], help="查询预留的已填/待决/释放范围")
    st.add_argument("rid")

    fs = sub.add_parser("file-status", parents=[common], help="查询文件完整区间图")
    fs.add_argument("fid")

    ca = sub.add_parser("cancel", parents=[common], help="取消预留（只释放未决定段）")
    ca.add_argument("rid")

    se = sub.add_parser("seal", parents=[common], help="封存文件（之后读取到末尾才是真 EOF）")
    se.add_argument("fid")

    rd = sub.add_parser("read", parents=[common], help="按 ordered/sparse 语义读取")
    rd.add_argument("fid")
    rd.add_argument("--offset", type=int, default=0)
    rd.add_argument("--length", type=int, default=None)
    rd.add_argument("--mode", choices=["ordered", "sparse"], default="ordered")
    rd.add_argument("--wait", type=float, default=0.0, help="等待边界变化的秒数")
    rd.add_argument("--raw", action="store_true", help="只输出字节（元信息走 stderr）")

    ex = sub.add_parser("export", parents=[common], help="导出为磁盘真实文件")
    ex.add_argument("fid")
    ex.add_argument("--out", required=True)
    ex.add_argument("--holes", choices=["zero", "sparse", "error"], default="zero")

    sub.add_parser("recovery", parents=[common], help="打印 WAL 恢复报告")

    b = sub.add_parser("bench", parents=[common], help="运行两种索引的读取成本对比基准")
    b.add_argument("--n", type=int, default=4000, help="段数量")
    b.add_argument("--seg-len", type=int, default=4096, help="每段字节数")

    sub.add_parser("demo", parents=[common], help="运行端到端演示脚本")

    return p


def main(argv: Optional[list[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    # --root 用 SUPPRESS 注册（见 build_parser 注释），这里补应用层默认值。
    if not getattr(args, "root", None):
        args.root = "./sfdata"

    if args.cmd == "serve":
        from .server import serve

        try:
            serve(args.root, host=args.host, port=args.port, verbose=args.verbose)
        except KeyboardInterrupt:
            return 0
        return 0

    if args.cmd == "bench":
        from bench.compare_read_cost import run_benchmark

        report = run_benchmark(n=args.n, seg_len=args.seg_len)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0

    if args.cmd == "demo":
        from examples.demo import main as demo_main

        return demo_main()

    service = FileService(args.root)
    try:
        if args.cmd == "create":
            _print_json(service.create_file(name=args.name, fid=args.fid).to_dict())
        elif args.cmd == "list":
            _print_json([f.to_dict() for f in service.list_files()])
        elif args.cmd == "reserve":
            if args.segments is not None:
                seg_lengths = [int(x) for x in args.segments.split(",") if x.strip()]
            elif args.length is not None:
                seg_lengths = args.length
            else:
                parser.error("reserve 需要 --length 或 --segments")
            _print_json(service.reserve(args.fid, seg_lengths, rid=args.rid).to_dict())
        elif args.cmd == "put":
            data = _read_bytes_arg(args)
            _print_json(
                service.write_segment(args.rid, args.index, data, expected_crc32=args.crc).to_dict()
            )
        elif args.cmd == "status":
            _print_json(service.reservation_status(args.rid).to_dict())
        elif args.cmd == "file-status":
            _print_json(service.file_status(args.fid))
        elif args.cmd == "cancel":
            _print_json(service.cancel_reservation(args.rid).to_dict())
        elif args.cmd == "seal":
            _print_json(service.seal_file(args.fid).to_dict())
        elif args.cmd == "read":
            result = service.read(
                args.fid,
                offset=args.offset,
                length=args.length,
                mode=args.mode,
                wait=args.wait,
            )
            if args.raw:
                sys.stdout.buffer.write(result.data)
                sys.stderr.write(
                    f"status={result.status.value} eof={result.eof} "
                    f"next_offset={result.next_offset} holes={[h.to_dict() for h in result.holes]}\n"
                )
            else:
                _print_json(result.to_dict())
        elif args.cmd == "export":
            _print_json(service.export(args.fid, args.out, holes=args.holes).to_dict())
        elif args.cmd == "recovery":
            _print_json(service.recovery_report())
        else:  # pragma: no cover
            parser.error(f"unknown command: {args.cmd}")
    except ServiceError as exc:
        print(json.dumps({"error": str(exc), "type": type(exc).__name__}, ensure_ascii=False),
              file=sys.stderr)
        return 1
    finally:
        service.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
