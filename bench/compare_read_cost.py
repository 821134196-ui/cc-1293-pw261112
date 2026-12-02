"""两种读取索引的读取成本对比基准。

在**同一份逻辑段划分**上分别跑
:class:`smallfile.index.OrderPreservingIndex`（保留顺序）与
:class:`smallfile.index.HoleAwareIndex`（允许有洞），统计：

* ``record_visits``     索引遍历的段记录数（线性成本的主指标）
* ``binary_comparisons`` 二分定位比较次数（log n 成本）
* ``read_ops``          合并后实际数据读取次数（≈ pread 系统调用数）
* ``bytes_read``        实际拷贝/读取的字节数
* ``delivered_bytes``   调用方最终拿到的字节数
* 中位墙钟时间

覆盖四种典型工作负载：

1. ``all_filled``          全段按序填完 —— 顺序全量读；
2. ``early_hole``          前缀填完后第一个洞 pending，其后全部填完
                           （典型“慢客户端占住队首段”）；
3. ``scattered_pending``   12% 段随机处于未决定（乱序点式投递/超时）；
4. ``scattered_released``  同样位置但已取消（决定洞）。

另外有随机点读（2000 次）与规模扫描（n 增长时的记录访问数）。

运行：``python3 bench/compare_read_cost.py [--n 4000] [--seg-len 4096]``
结果写入 ``bench/results.json`` 与 ``bench/RESULTS.md``。
"""

from __future__ import annotations

import argparse
import json
import random
import statistics
import sys
import time
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from smallfile.index import (  # noqa: E402
    HoleAwareIndex,
    IndexStats,
    OrderPreservingIndex,
    locate_index,
)
from smallfile.model import Extent, State  # noqa: E402

BENCH_DIR = Path(__file__).resolve().parent


# ---------------------------------------------------------------------------
# 工作负载构造
# ---------------------------------------------------------------------------


def build_partition(n: int, seg_len: int, pattern: str, seed: int = 20261203) -> list[Extent]:
    rng = random.Random(seed)
    extents: list[Extent] = []
    for i in range(n):
        start, end = i * seg_len, (i + 1) * seg_len
        state = State.FILLED
        if pattern == "all_filled":
            state = State.FILLED
        elif pattern == "early_hole":
            first_hole = max(1, n // 10)
            state = State.PENDING if i == first_hole else State.FILLED
        elif pattern == "scattered_pending":
            state = State.PENDING if rng.random() < 0.12 else State.FILLED
        elif pattern == "scattered_released":
            state = State.RELEASED if rng.random() < 0.12 else State.FILLED
        else:
            raise ValueError(pattern)
        extents.append(Extent(start=start, end=end, state=state, rid="r-bench", seg=i))
    return extents


def build_buffer(extents: list[Extent], seg_len: int) -> bytearray:
    """构造与逻辑地址等长的内存数据面（模拟 backing file）。"""

    total = extents[-1].end if extents else 0
    buf = bytearray(total)
    for e in extents:
        if e.state is State.FILLED:
            # 每段填充可辨识的确定性字节。
            buf[e.start:e.end] = bytes([e.seg & 0xFF]) * e.length
    return buf


def make_read_fn(buf: bytearray) -> Callable[[int, int], bytes]:
    def read_fn(offset: int, length: int) -> bytes:
        return bytes(buf[offset : offset + length])

    return read_fn


PATTERNS = [
    ("all_filled", "全部按序填完"),
    ("early_hole", "队首附近一个未决定洞，其后已填"),
    ("scattered_pending", "12% 随机未决定洞（乱序/超时）"),
    ("scattered_released", "12% 随机已取消洞（决定洞）"),
]


# ---------------------------------------------------------------------------
# 测量
# ---------------------------------------------------------------------------


def _median_us(values_ns: list[int]) -> float:
    return round(statistics.median(values_ns) / 1000.0, 2)


def measure_full_scan(
    index: Any, extents: list[Extent], read_fn: Callable[[int, int], bytes], repeats: int = 7
) -> dict[str, Any]:
    timings: list[int] = []
    last_stats: dict[str, Any] = {}
    delivered = 0
    reasons: list[str] = []
    for _ in range(repeats):
        stats = IndexStats(strategy=index.name)
        scan = index.scan(extents, read_fn, offset=0, length=None, stats=stats)
        timings.append(stats.elapsed_ns)
        last_stats = stats.to_dict()
        delivered = sum(len(d) for _, d in scan.chunks)
        reasons.append(scan.reason)
    return {
        "reason": reasons[-1],
        "delivered_bytes": delivered,
        "requested_bytes": extents[-1].end,
        "coverage_pct": round(100.0 * delivered / extents[-1].end, 2),
        "median_wall_us": _median_us(timings),
        "min_wall_us": round(min(timings) / 1000.0, 2),
        **last_stats,
    }


def measure_point_reads(
    index: Any, extents: list[Extent], read_fn: Callable[[int, int], bytes],
    n: int, seg_len: int, count: int = 2000, seed: int = 7,
) -> dict[str, Any]:
    rng = random.Random(seed)
    total = extents[-1].end
    offsets = [rng.randrange(0, max(1, total - seg_len)) for _ in range(count)]
    stats = IndexStats(strategy=index.name)
    t0 = time.perf_counter_ns()
    filled_hits = 0
    hole_hits = 0
    for off in offsets:
        data, hole, _ = index.point_read(extents, read_fn, off, seg_len, stats=stats)
        if data is not None:
            filled_hits += 1
        elif hole is not None:
            hole_hits += 1
    elapsed_ns = time.perf_counter_ns() - t0
    return {
        "calls": count,
        "filled_hits": filled_hits,
        "hole_hits": hole_hits,
        "binary_comparisons": stats.binary_comparisons,
        "avg_comparisons_per_call": round(stats.binary_comparisons / count, 3),
        "record_visits": stats.record_visits,
        "read_ops": stats.read_ops,
        "median_wall_us_total": round(elapsed_ns / 1000.0, 2),
        "avg_wall_us_per_call": round(elapsed_ns / count / 1000.0, 3),
    }


def measure_scale(index: Any, pattern: str, seg_len: int, sizes: list[int]) -> list[dict[str, Any]]:
    rows = []
    for n in sizes:
        extents = build_partition(n, seg_len, pattern)
        buf = build_buffer(extents, seg_len)
        stats = IndexStats(strategy=index.name)
        scan = index.scan(extents, make_read_fn(buf), 0, None, stats=stats)
        rows.append({
            "n_segments": n,
            "total_mb": round(n * seg_len / 1024 / 1024, 2),
            "reason": scan.reason,
            "record_visits": stats.record_visits,
            "read_ops": stats.read_ops,
            "delivered_mb": round(sum(len(d) for _, d in scan.chunks) / 1024 / 1024, 2),
            "wall_us": round(stats.elapsed_ns / 1000.0, 2),
        })
    return rows


def run_benchmark(n: int = 4000, seg_len: int = 4096) -> dict[str, Any]:
    ordered = OrderPreservingIndex()
    sparse = HoleAwareIndex()

    report: dict[str, Any] = {
        "config": {"n_segments": n, "seg_len_bytes": seg_len, "total_mb": round(n * seg_len / 1048576, 2)},
        "full_scan": {},
        "point_reads": {},
        "scale": {},
        "complexity": {
            "ordered_full_scan": "O(k) 顺序游标推进，k=第一个非 filled 段的位置；遇洞即停，无二分",
            "sparse_full_scan": "O(log n + m)，m=请求区间内相交段数（含洞）；可绕洞交付",
            "point_read_both": "O(log n) 二分定位 + O(1) 段读取",
        },
    }

    for pattern, label in PATTERNS:
        extents = build_partition(n, seg_len, pattern)
        buf = build_buffer(extents, seg_len)
        read_fn = make_read_fn(buf)
        report["full_scan"][pattern] = {
            "label": label,
            "ordered": measure_full_scan(ordered, extents, read_fn),
            "sparse": measure_full_scan(sparse, extents, read_fn),
        }

    # 随机点读在“全填”与“散布洞”两种划分上各跑一次。
    for pattern in ("all_filled", "scattered_pending"):
        extents = build_partition(n, seg_len, pattern)
        buf = build_buffer(extents, seg_len)
        read_fn = make_read_fn(buf)
        report["point_reads"][pattern] = {
            "ordered": measure_point_reads(ordered, extents, read_fn, n, seg_len),
            "sparse": measure_point_reads(sparse, extents, read_fn, n, seg_len),
        }

    for pattern in ("early_hole", "scattered_pending"):
        report["scale"][pattern] = {
            "ordered": measure_scale(ordered, pattern, seg_len, [1000, 4000, 16000]),
            "sparse": measure_scale(sparse, pattern, seg_len, [1000, 4000, 16000]),
        }

    return report


# ---------------------------------------------------------------------------
# 文本 / Markdown 输出
# ---------------------------------------------------------------------------


def _fmt_table(headers: list[str], rows: list[list[Any]]) -> str:
    str_rows = [[str(c) for c in row] for row in rows]
    widths = [len(h) for h in headers]
    for row in str_rows:
        for i, c in enumerate(row):
            widths[i] = max(widths[i], len(c))
    line = "  ".join(h.ljust(widths[i]) for i, h in enumerate(headers))
    sep = "  ".join("-" * widths[i] for i in range(len(headers)))
    body = "\n".join("  ".join(c.ljust(widths[i]) for i, c in enumerate(row)) for row in str_rows)
    return "\n".join([line, sep, body])


def render_text(report: dict[str, Any]) -> str:
    cfg = report["config"]
    out: list[str] = []
    out.append("=" * 78)
    out.append(f"读取索引成本对比  n={cfg['n_segments']} 段 x {cfg['seg_len_bytes']}B "
                f"= {cfg['total_mb']} MiB")
    out.append("=" * 78)

    for pattern, block in report["full_scan"].items():
        out.append("")
        out.append(f"[场景] {pattern} —— {block['label']}")
        rows = []
        for strategy in ("ordered", "sparse"):
            m = block[strategy]
            rows.append([
                strategy, m["reason"], f"{m['coverage_pct']}%",
                m["record_visits"], m["binary_comparisons"], m["read_ops"],
                f"{m['bytes_read']/1048576:.2f}MiB", m["median_wall_us"],
            ])
        out.append(_fmt_table(
            ["index", "stop", "delivered", "visits", "bincmp", "preads", "bytes", "med_us"],
            rows,
        ))

    out.append("")
    out.append("[场景] 2000 次随机点读")
    for pattern, block in report["point_reads"].items():
        out.append(f"  -- partition={pattern}")
        rows = []
        for strategy in ("ordered", "sparse"):
            m = block[strategy]
            rows.append([
                strategy, m["filled_hits"], m["hole_hits"],
                m["avg_comparisons_per_call"], m["read_ops"], m["avg_wall_us_per_call"],
            ])
        out.append(_fmt_table(
            ["index", "filled_hit", "hole_hit", "avg_bincmp", "preads", "avg_us/call"],
            rows,
        ))

    for pattern, block in report["scale"].items():
        out.append("")
        out.append(f"[规模扫描] pattern={pattern}（record_visits / wall_us / delivered MiB）")
        for strategy in ("ordered", "sparse"):
            out.append(f"  {strategy}:")
            rows = [[r["n_segments"], r["record_visits"], r["read_ops"],
                     r["delivered_mb"], r["wall_us"], r["reason"]] for r in block[strategy]]
            out.append(_fmt_table(
                ["n", "visits", "preads", "deliv_MiB", "wall_us", "reason"], rows,
            ))

    out.append("")
    out.append("结论（见 README “读取成本对比”）：")
    out.append("  * 全填顺序读：两者都遍历 N 条记录；ordered 从游标直取首段、")
    out.append("    少一次二分；sparse 固定 O(log n) 定位 + 块/洞结构。")
    out.append("  * 洞口场景：ordered 在第一个洞处停止，访问量≈洞前位置，")
    out.append("    但交付不了洞后数据且必须把边界报告为 pending/gap 而非 EOF；")
    out.append("    sparse 访问全部相交段（含洞记录），多付 O(洞数) 遍历，")
    out.append("    却能绕洞交付其余字节并给出精确洞清单。")
    return "\n".join(out)


def render_markdown(report: dict[str, Any]) -> str:
    cfg = report["config"]
    lines = [
        "# 读取索引成本对比（自动生成）",
        "",
        f"配置：`n={cfg['n_segments']}` 段 × `seg_len={cfg['seg_len_bytes']}` B "
        f"≈ {cfg['total_mb']} MiB；数据面为内存缓冲（隔离索引成本，"
        "生产中 `read_fn` 即 `DataFile.pread`）；墙钟为 7 次中位数。",
        "",
        "## 1. 全区间顺序扫描",
        "",
        "| 场景 | 索引 | 停止原因 | 交付占比 | 记录访问 | 二分比较 | 读次数 | 读取字节 | 中位墙钟(µs) |",
        "|---|---|---|---|---:|---:|---:|---:|---:|",
    ]
    for pattern, block in report["full_scan"].items():
        label = block["label"]
        for strategy in ("ordered", "sparse"):
            m = block[strategy]
            lines.append(
                f"| {pattern}（{label}） | {strategy} | {m['reason']} | "
                f"{m['coverage_pct']}% | {m['record_visits']} | {m['binary_comparisons']} | "
                f"{m['read_ops']} | {m['bytes_read']:,} | {m['median_wall_us']:,} |"
            )
    lines += [
        "",
        "## 2. 2000 次随机点读",
        "",
        "| 划分 | 索引 | 命中filled | 命中洞 | 平均二分比较 | 读次数 | 平均µs/次 |",
        "|---|---|---:|---:|---:|---:|---:|",
    ]
    for pattern, block in report["point_reads"].items():
        for strategy in ("ordered", "sparse"):
            m = block[strategy]
            lines.append(
                f"| {pattern} | {strategy} | {m['filled_hits']} | {m['hole_hits']} | "
                f"{m['avg_comparisons_per_call']} | {m['read_ops']} | {m['avg_wall_us_per_call']} |"
            )
    for pattern, block in report["scale"].items():
        lines += ["", f"## 3. 规模扫描：{pattern}", "",
                  "| 索引 | n | 记录访问 | 读次数 | 交付MiB | 墙钟µs | 停止原因 |",
                  "|---|---|---:|---:|---:|---:|---|"]
        for strategy in ("ordered", "sparse"):
            for r in block[strategy]:
                lines.append(
                    f"| {strategy} | {r['n_segments']} | {r['record_visits']} | "
                    f"{r['read_ops']} | {r['delivered_mb']} | {r['wall_us']} | {r['reason']} |"
                )
    lines += [
        "",
        "## 4. 复杂度模型",
        "",
        "- 保留顺序索引：顺序游标扫描 O(k)，k 为第一个非 filled 段之前的段数；"
        "从 offset=0 起无需二分；遇到洞口即停，语义上只能交付连续已填前缀。",
        "- 允许有洞索引：O(log n) 二分定位 + O(m) 枚举相交段（m 含洞记录）；"
        "可越过洞口交付后续 filled run，并输出精确洞区间。",
        "- 随机点读：两者均为 O(log n) 二分 + O(1) 读取，常数差异来自结构封装。",
        "",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="两种读取索引成本对比")
    parser.add_argument("--n", type=int, default=4000)
    parser.add_argument("--seg-len", type=int, default=4096)
    args = parser.parse_args(argv)

    report = run_benchmark(n=args.n, seg_len=args.seg_len)
    print(render_text(report))

    (BENCH_DIR / "results.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    (BENCH_DIR / "RESULTS.md").write_text(render_markdown(report), encoding="utf-8")
    print(f"\n[bench] 已写入 {BENCH_DIR / 'results.json'}")
    print(f"[bench] 已写入 {BENCH_DIR / 'RESULTS.md'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
