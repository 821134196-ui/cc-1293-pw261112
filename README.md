# 可追加小文件服务（pointwise-delivery）

一个**纯 Python 3.11 标准库**实现的可追加小文件服务。核心场景：客户端一次写
多段字节时，服务端先返回一组**逻辑预留区间**；段可以乱序、点式投递；请求
超时后可以查询哪些范围已经落盘；取消只能释放仍未决定的段；一个慢客户端不能
阻塞无关文件；读者永远不会把“未决定的洞口”误判成 EOF。所有状态转移写
CRC 校验的追加日志，重启可恢复，段字节落在真实磁盘文件上，并可导出为真实
交付文件。仓库还附带两种读取索引（保留顺序 vs 允许有洞）在同一负载下的
成本对比基准与报告。

- 语言/依赖：Python ≥ 3.11，**零第三方依赖**（`unittest` / `http.server` /
  `urllib` / `argparse` / `json` / `zlib` / `threading`）。
- 验证：`python3 -m unittest discover -s tests -t .` → **26 tests OK**；
  `python3 examples/demo.py` → 8 节端到端演示全部通过（`DEMO OK`）。
- 成本报告：[`bench/RESULTS.md`](bench/RESULTS.md)（自动生成）、
  [`bench/results.json`](bench/results.json)（机器可读）。

---

## 目录

1. [需求 → 设计映射](#1-需求--设计映射)
2. [快速开始](#2-快速开始)
3. [仓库结构](#3-仓库结构)
4. [核心模型：逻辑区间划分与状态机](#4-核心模型逻辑区间划分与状态机)
5. [读取语义：五种边界状态与 EOF 不变量](#5-读取语义五种边界状态与-eof-不变量)
6. [两种读取索引与成本对比](#6-两种读取索引与成本对比)
7. [真实文件、WAL 与崩溃恢复](#7-真实文件wal-与崩溃恢复)
8. [并发与慢客户端隔离](#8-并发与慢客户端隔离)
9. [HTTP API](#9-http-api)
10. [Python 客户端：超时查询与幂等补写](#10-python-客户端超时查询与幂等补写)
11. [命令行](#11-命令行)
12. [测试与演示](#12-测试与演示)
13. [设计取舍与边界](#13-设计取舍与边界)

---

## 1. 需求 → 设计映射

| 原始需求 | 实现机制 | 主要证据 |
|---|---|---|
| 写多段字节时拿到的是**逻辑预留区间** | 每次 `reserve(fid, [l0,l1,...])` 从文件高水位 `hwm` 切出连续分区，每段一个 `Extent[start,end)`，随响应返回；偏移单调递增、永不复用 | `smallfile/service.py:reserve`；`tests/test_service.py::test_reserve_returns_logical_partition` |
| 请求超时可**查询已填范围** | 客户端用线程池 + 预算等待，超时不取消底层任务（服务端可能仍在写），随即 `GET /v1/reservations/<rid>` 拿 `filled_ranges/pending_ranges`；段写按 `(rid,index)` 幂等，重试安全 | `smallfile/client.py:Client.upload/fill_missing`；`tests/test_service.py::test_timeout_then_query_filled_then_complete`；`tests/test_http.py::test_client_timeout_then_query_filled_ranges`（假慢上游 wire 测试） |
| **取消只能释放未决定部分** | `cancel` 只把 `PENDING` 段改成 `RELEASED`；`FILLED` 段保留可读；取消幂等；向已释放段写入返回 409 | `service.py:cancel_reservation`；`test_cancel_releases_only_undecided`；demo 第 5 节 |
| 慢客户端不能堵住**所有无关文件** | `ThreadingHTTPServer` 每连接一线程，请求体读取在handler 线程内、不持业务锁；每个文件一把独立 `RLock`+`Condition`，全局注册表锁只短暂持有；WAL 锁独立 | `smallfile/server.py`；`tests/test_http.py::test_slow_client_on_one_file_does_not_block_another`（裸 socket 只发 10/1000 字节卡住 A，B 文件完整上传 < 3s）；demo 第 6 节 |
| 读者不能越过**未决定洞口**误以为 EOF | 读结果有 5 种边界状态；`eof=True` 当且仅当 `status=eof`（已 seal 且读到末尾）。ordered 遇首个非 filled 段即停并报 `pending/gap`；sparse 绕洞交付并返回精确 `holes` 清单；`wait` 可在条件变量上等待边界变化 | `smallfile/model.py:ReadStatus`、`smallfile/index.py`、`service.py:_map_*_status`；`test_reader_must_not_treat_pending_hole_as_eof`、`test_ordered_read_stops_at_decided_gap_sparse_skips`、`test_tail_follow_at_hwm_waits_for_new_data` |
| 交付**真实文件** | 段字节 `pwrite`+`fsync` 到 `root/data/<fid>.dat`（`ftruncate` 到 hwm，天然稀疏）；`export` 原子落盘真实交付文件，支持 `zero`（显式零填充）/`sparse`（文件系统洞）/`error`（有洞即失败） | `smallfile/backend.py`、`service.py:export/assemble`；`test_export_materializes_real_file`、`test_backing_file_is_real_sparse_file`；demo 第 7 节 |
| **日志恢复** | `root/wal.log` 为每行一条 canonical JSON + CRC32 的追加日志，`write→flush→fsync`；重启校验 CRC、截断撕裂尾、重放 5 类事件重建全部状态；重放后只做“只扩展”的数据文件兜底 | `smallfile/wal.py`、`service.py:_recover/_apply_event`；`tests/test_recovery.py`（重放计数/范围/数据、撕裂尾截断、二次重扫干净）；demo 第 7 节 |
| **分别比较**保留顺序与允许有洞索引的读取成本 | 同一套 `Extent` 划分上跑 `OrderPreservingIndex` 与 `HoleAwareIndex`，统计记录访问、二分比较、读次数、字节数、墙钟；4 种负载 + 2000 次随机点读 + 规模扫描；产出 `bench/RESULTS.md`/`results.json` | `bench/compare_read_cost.py`；`tests/test_index.py`；[第 6 节](#6-两种读取索引与成本对比) |

---

## 2. 快速开始

```bash
# 环境：Python 3.11+，无需安装任何依赖
python3 --version

# 1) 全部 26 个测试（约 10 秒，含真实 HTTP 与线程并发用例）
./run_tests.sh
# 或：python3 -m unittest discover -s tests -t . -v

# 2) 八节端到端演示（临时目录，自动跑完语义/隔离/恢复/基准）
python3 examples/demo.py
# 或：python3 main.py demo

# 3) 重新生成两种索引的成本报告（写 bench/results.json 与 bench/RESULTS.md）
python3 bench/compare_read_cost.py

# 4) 启动 HTTP 服务（默认根目录 ./sfdata，端口 8765）
python3 main.py serve --root /tmp/sf-store --host 127.0.0.1 --port 8765 --verbose
```

也可以直接用库：

```python
from smallfile import FileService, Client

svc = FileService("/tmp/sf-store")          # 构造即重放 WAL 恢复
with Client.inprocess(svc) as client:       # 进程内客户端（测试/嵌入用）
    f = client.create_file("report.bin")
    out = client.upload(f["fid"], [b"hello", b"world"], timeout=5.0)
    print(out.ok, out.filled_ranges())
svc.close()
```

---

## 3. 仓库结构

```
.
├── main.py                     # 根入口：把仓库根加入 sys.path 后调用 smallfile.cli
├── conftest.py                 # pytest 收集引导（把 /workspace 加入 sys.path）
├── requirements.txt            # 仅说明 stdlib-only，无第三方依赖
├── run_tests.sh                # 一键 unittest
├── README.md                   # 本文档
├── smallfile/                  # 服务实现（包）
│   ├── model.py                #   领域模型：Extent/Reservation/ReadResult/Hole、
│   │                           #   State 状态机、ReadStatus 五态、错误体系
│   ├── wal.py                  #   WAL：canonical JSON + CRC32、追加/fsync、
│   │                           #   撕裂尾扫描与 valid_offset
│   ├── backend.py              #   DataFile：os.pread/pwrite 短读写循环、
│   │                           #   ftruncate、fsync、真实 st_size/st_blocks
│   ├── index.py                #   两种读取索引 + IndexStats 计数器 + locate 二分
│   ├── service.py              #   FileService：预留/写段/查询/取消/读取/
│   │                           #   装配/导出/恢复（每文件锁 + Condition）
│   ├── client.py               #   Transport 协议、InProcessTransport、
│   │                           #   HttpTransport(urllib)、Client/HttpClient、
│   │                           #   UploadOutcome、upload/fill_missing 超时流程
│   ├── server.py               #   ThreadingHTTPServer + 全部 HTTP 路由/头
│   └── cli.py                  #   argparse 子命令 CLI（--root 前后均可）
├── bench/
│   ├── compare_read_cost.py    #   基准：负载构造、计数、7 次中位数、
│   │                           #   文本/Markdown/JSON 报告
│   ├── results.json            #   最近一次完整结果（机器可读）
│   └── RESULTS.md              #   最近一次完整结果（人读）
├── examples/
│   └── demo.py                 #   8 节叙事演示（含 BlockingTransport 与裸 socket
│                               #   慢客户端、重启恢复、撕裂尾、导出、基准）
└── tests/                      # 26 个 unittest（可被 pytest 直接收集）
    ├── test_service.py         #   10：分区/校验/乱序幂等/超时流程/取消/
    │                           #   EOF 语义/洞口索引/tail wait/导出/16 线程并发
    ├── test_recovery.py        #   3：重启全量恢复、撕裂尾截断、真实稀疏文件
    ├── test_http.py            #   4：HTTP 全流程、错误码、慢客户端隔离、
    │                           #   假慢上游上的客户端超时查询
    ├── test_index.py           #   6：二分边界、全填、洞口穿越、决定洞、
    │                           #   区间扫描、基准冒烟
    └── test_cli.py             #   3：参数顺序解析、--root 落位、子进程全链路
```

运行时状态目录布局（`--root` 指定）：

```
<root>/
├── wal.log                 # 追加事件日志（每行一条带 crc32 的 JSON）
└── data/
    └── <fid>.dat           # 每个逻辑文件一个真实 backing 文件
                            # （大小 = hwm；未填区间是稀疏零洞）
```

---

## 4. 核心模型：逻辑区间划分与状态机

### 4.1 单调划分，而不是“一个可覆盖的文件偏移”

每个文件维护逻辑字节地址空间 `[0, hwm)`。一次多段预留把**当前 hwm 之后**
的一段连续地址切给本次写入的各段：

```
文件 fid，hwm 随预留单调增长（偏移永不复用）

一次 reserve(fid, [8,10,12,14]) 得到 rid=r_xxx，base=0：
  segment 0: [ 0,  8)  8B   ┐
  segment 1: [ 8, 18) 10B   ├─ 同属一个 Reservation，共享 rid
  segment 2: [18, 30) 12B   │   可任意顺序点式投递
  segment 3: [30, 44) 14B   ┘
  hwm = 44

第二次 reserve(fid, [60]) 从 44 开始：[44,104)，hwm=104
（即使第一次的段全是 pending，第二次也照常拿到更高偏移 ——
  慢客户端只在地址空间里留下洞，不会霸占后续坐标）
```

所有 `Extent` 首尾相接，恰好构成 `[0,hwm)` 的划分；这让“有洞”成为一等
公民，也让两种索引有了可比的结构。

### 4.2 段状态机

```
                 write_segment 成功（数据 fsync + WAL 提交）
        PENDING ───────────────────────────────────────► FILLED（不可变）
           │                                                ▲
           │ cancel_reservation（仅 pending 段）            │ 重复写相同字节
           ▼                                                │ → 幂等 Ack
        RELEASED（已决定的洞，永远不会再有数据）             │
           └─ 对该段 write_segment → 409 ReservationCanceledError
```

- `PENDING`：已预留、字节未到或未确认——**结果未决定**。服务端可能仍在
  处理超时前发出的写请求。
- `FILLED`：字节已写入 `data/<fid>.dat` 并 fsync，`segment_filled` 事件
  已追加并 fsync（提交点）。内容由 `crc32` 校验；同段重写相同字节返回
  `idempotent=true` 的 Ack；不同字节返回 409。
- `RELEASED`：取消产生的**决定洞**。已填段不受取消影响，仍可读取。

文件本身还有 `sealed` 标志：封存后拒绝新预留；封存 + 读到末尾才是 EOF。

### 4.3 范围视图

`GET /v1/reservations/<rid>`（或 CLI `status`）返回：

```json
{
  "rid": "r_2b48...", "fid": "f_2b19...", "base": 0, "end": 44,
  "total_length": 44, "canceled": false,
  "segments": [ {"seg": 0, "start": 0, "end": 8, "state": "filled", "crc32": 907060870} ],
  "filled_ranges":   [[0, 8]],
  "pending_ranges":   [[8, 18], [18, 30], [30, 44]],
  "released_ranges":  []
}
```

超时客户端只需要 `filled_ranges` / `pending_ranges` 就能决定补写哪些段。

---

## 5. 读取语义：五种边界状态与 EOF 不变量

`ReadResult.status` 是一次读取的**边界结论**，而不只是“成功/失败”：

| status | 含义 | `eof` | ordered 行为 | sparse 行为 |
|---|---|---:|---|---|
| `complete` | 请求区间已全部由 filled 满足 | false | 交付请求的连续字节 | 交付全部相交 filled 块 |
| `pending` | 路径上遇到 **PENDING 未决定洞**（或 `wait` 超时仍开放尾部） | **false** | 在第一个 pending 段前停止，`next_offset`/`blocked_at` 指向洞口 | 绕开该洞，交付洞前后所有 filled run，`holes` 中标 `kind=pending` |
| `gap` | 遇到 **RELEASED 已取消洞** | **false** | 同样在首个洞前停止（有序流无法越过决定洞） | 跳过洞继续交付，`holes` 中标 `kind=released` |
| `open_end` | 读到当前 hwm 且无洞，但文件**未封存**，之后可能追加 | **false** | 返回已填前缀 | 同左 |
| `eof` | 文件已 **sealed** 且读取到达逻辑末尾 | **true** | 完整流结束 | 完整流结束 |

关键不变量（由 `ReadResult.eof`  property 与 HTTP `X-EOF` 头双重保证）：

> **只要存在 pending 洞口，或文件尚未 seal，任何读取都不可能报告 EOF。**

`read(..., wait=seconds)` 在边界为 `pending/open_end` 时于文件
`Condition` 上等待（每 0.25s 醒一次重估，状态变更时 `notify_all`），
段填完、取消、新预留、封存都会唤醒读者。`tests/test_service.py` 中有
“后台 0.3s 填洞 + `wait=3` 一次读全”和“hwm 处 tail follow 等新数据”
两个用例。

HTTP 原始字节模式（`?raw=1` 或 `Accept: application/octet-stream`）把
边界语义放在响应头里，方便非 JSON 客户端：

```
X-Read-Status: pending          # complete|pending|gap|open_end|eof
X-Read-Mode: ordered
X-EOF: 0                        # 只有 eof 才是 1
X-Next-Offset: 100
X-HWM: 300
X-Blocked-At: 100
X-Holes: <base64(canonical JSON holes)>
```

---

## 6. 两种读取索引与成本对比

两种索引消费**同一份 `Extent` 划分和同一个 `read_fn`**（服务里就是
`DataFile.pread`），因此对比是公平的：

- **`OrderPreservingIndex`（`ordered`，保留顺序）**：从游标 0 顺序推进
  记录（offset=0 时连二分都不做），把相邻 filled 段合并成一次读取；遇到
  第一个非 filled 段立即停止，并产出与该洞相交的 `Hole`。成本
  `O(k)`，`k` = 第一个非 filled 段之前的记录数。
- **`HoleAwareIndex`（`sparse`，允许有洞）**：先 `locate_index` 二分定位
  （返回最大的 `start <= offset` 的段，边界 `[start,end)` 归属后段），
  再枚举所有与请求区间相交的段（含洞记录），合并相邻 filled run、输出
  精确洞清单。成本 `O(log n + m)`，`m` = 相交段数。

每次扫描返回 `IndexStats`：`record_visits`（遍历记录数）、
`binary_comparisons`（二分比较次数）、`locate_calls`、`read_ops`
（合并后的读取次数 ≈ pread 系统调用数）、`bytes_read`、
`runs_emitted`、`holes_emitted`、`elapsed_ns`。

### 6.1 实测结果（n=4000 段 × 4096 B ≈ 15.62 MiB，种子 20261203，墙钟为 7 次中位数）

数据面用内存缓冲 `bytearray` + 切片 `read_fn`，**隔离索引本身的成本**
（生产中 `read_fn` 换成 `pread`，计数模型不变，只是每次读取多一次系统
调用/拷贝）。完整表见 [`bench/RESULTS.md`](bench/RESULTS.md)。

**全区间顺序扫描：**

| 负载 | 索引 | 停止原因 | 交付占比 | 记录访问 | 二分比较 | 读次数 | 读取字节 | 中位墙钟 µs |
|---|---|---|---:|---:|---:|---:|---:|---:|
| 全填 `all_filled` | ordered | end | 100.0% | 4000 | 0 | 1 | 16,384,000 | 2,642 |
| 全填 `all_filled` | sparse | end | 100.0% | 4000 | 12 | 1 | 16,384,000 | 3,123 |
| 队首一个洞 `early_hole`（洞在第 400 段） | ordered | pending | **10.0%** | **401** | 0 | 1 | 1,638,400 | **191** |
| 队首一个洞 `early_hole` | sparse | pending | **99.97%** | 4000 | 12 | 2 | 16,379,904 | 3,051 |
| 12% 随机未决定洞 `scattered_pending` | ordered | pending | **0.03%** | **2** | 0 | 1 | 4,096 | **1.9** |
| 12% 随机未决定洞 | sparse | pending | **88.03%** | 4000 | 12 | **416** | 14,422,016 | 3,457 |
| 12% 随机已取消洞 `scattered_released` | ordered | released | 0.03% | 2 | 0 | 1 | 4,096 | 1.6 |
| 12% 随机已取消洞 | sparse | released | 88.03% | 4000 | 12 | 416 | 14,422,016 | 3,074 |

**2000 次随机点读**（每点读 4096 B）：

| 划分 | 索引 | 命中 filled | 命中洞 | 平均二分比较/次 | 平均 µs/次 |
|---|---|---:|---:|---:|---:|
| all_filled | ordered | 2000 | 0 | 11.973 | 2.24 |
| all_filled | sparse | 2000 | 0 | 11.973 | 1.99 |
| scattered_pending | ordered | 1738 | 262 | 11.973 | 2.07 |
| scattered_pending | sparse | 1738 | 262 | 11.973 | 1.99 |

**规模扫描（记录访问 / 交付 MiB）：**

| 负载 | 索引 | n=1000 | n=4000 | n=16000 |
|---|---|---|---|---|
| early_hole | ordered visits / 交付 | 101 / 0.39 MiB | 401 / 1.56 MiB | 1601 / 6.25 MiB |
| early_hole | sparse visits / 读次数 / 交付 | 1000 / 2 / 3.9 MiB | 4000 / 2 / 15.62 MiB | 16000 / 2 / 62.5 MiB |
| scattered_pending | ordered visits / 交付 | 2 / ≈0 | 2 / ≈0 | 2 / ≈0 |
| scattered_pending | sparse visits / 读次数 / 交付 | 1000 / 113 / 3.41 MiB | 4000 / 416 / 13.75 MiB | 16000 / 1710 / 54.93 MiB |

### 6.2 结论与选型

- **计数成本是比墙钟更稳的成本模型**。墙钟在全填 happy path 上被
  15.6 MiB 内存拷贝主导，两种索引都只发 1 次合并读取、差异在噪声内
  （µs 级差异相对 2.6–3.1 ms 的拷贝时间）；真正的结构性差异体现在
  `record_visits` 与 `read_ops` 上。
- **保留顺序索引 = 严格顺序消费的最优解**：从 0 起零二分、O(k) 游标，
  第一个洞就停，成本只与“洞前有多少段”有关（early_hole 下 401 次访问、
  191 µs 即返回边界）。它天然匹配“顺序流 + 到洞即停 + `wait` 等补齐”
  的消费模式（如边上传边顺序读的管道）。代价是**洞后已填数据完全不可
  达**，且调用方必须处理 `pending/gap/open_end` 而不是把短读当 EOF。
- **允许有洞索引 = 重组/修补/清单场景的解**：固定 `O(log n)` 定位加
  `O(m)` 枚举，能越过任意洞口交付后面的 filled run（early_hole 交付
  99.97%，scattered 交付 88.03%），并给出精确洞区间供上层决定等待、
  补写还是用零/稀疏导出。代价是遍历全部相交记录、洞多时合并读次数上升
  （12% 洞 → 416 次 pread），以及每次扫描固定 ~12 次二分。
- **随机点读两者等价**：都是 `O(log n)` 二分 + `O(1)` 段读取，
  ~12 次比较、约 2 µs/次；点读场景不需要为“有洞”付出额外代价。
- 两种模式在服务端都可用 `read?mode=ordered|sparse` 选择，索引统计随
  JSON 响应的 `index_stats` 返回，便于线上按请求观测。

复现：`python3 bench/compare_read_cost.py [--n 4000] [--seg-len 4096]`，
结果覆盖写入 `bench/results.json` 与 `bench/RESULTS.md`（基准使用固定
种子与 7 次中位数，计数指标完全确定，墙钟随机器负载波动）。

---

## 7. 真实文件、WAL 与崩溃恢复

### 7.1 写路径与提交顺序

段写入（`FileService.write_segment`）在该文件的锁内执行：

1. 校验段下标、长度（必须等于预留长度）、可选 `expected_crc32`；
2. 计算 `crc32(data)`，处理幂等/冲突/已释放三种状态；
3. `DataFile.pwrite(start, data)` 带短写循环，随后 `fsync` 数据文件；
4. `Wal.append("segment_filled", ...)`：canonical JSON（键排序、紧凑
   分隔符）+ `crc32`，写一行 `\n`，`flush` + `fsync` —— **这是提交点**；
5. 内存 `Extent` 置 `FILLED`、记录 crc/时间，`Condition.notify_all()`。

预留同理：先追加 `reserved` 事件并 fsync，再建内存状态，然后
`ftruncate(hwm)` + fsync 把 backing 文件推到逻辑高水位（未填段成为
不占块的稀疏洞）。`file_created` / `canceled` / `sealed` 均为同一套
WAL 机制。

### 7.2 WAL 格式

每行一条记录：

```json
{"seq":4,"ts":1796253551.2,"type":"segment_filled",
 "data":{"fid":"f_2b19...","rid":"r_2b48...","i":1,"start":5,"end":12,
         "length":7,"crc32":818614529},"crc32":1234567890}
```

- `crc32` 覆盖除 crc 字段外的 canonical 载荷；读取时逐行校验。
- 事件类型：`file_created`、`reserved`（含每段 `i/start/end/length`）、
  `segment_filled`、`canceled`（含被释放段列表）、`sealed`。
- WAL 自身有锁，多线程追加串行；`seq` 单调，恢复后从 `last_seq` 续号。

### 7.3 恢复流程（`FileService.__init__` → `_recover`）

1. `read_wal(wal.log)` 按行读取并校验 CRC：遇到第一条 CRC 错误/不完整
   半行即停止，记录 `valid_offset` 与 `torn_tail`；
2. 若存在撕裂尾，`os.truncate(wal, valid_offset)` 截断（崩溃在写半行/
   fsync 前的窗口），并在报告中返回 `torn_tail_bytes_truncated` 与
   `torn_reason`；
3. 顺序重放所有完整事件，重建 `FileState`、`Reservation`、`Extent`
   状态机、rid→fid 索引与 `sealed` 标志；事件处理本身幂等（重复
   fid/rid 跳过）；
4. 对每个 backing 文件做**只扩展**兜底：`if data.size() < hwm: resize(hwm)`，
   覆盖“reserved 已落 WAL 但 ftruncate 前崩溃”的窗口；
5. 返回恢复报告：`events_replayed / event_counts / last_seq /
   torn_tail_bytes_truncated / torn_reason / files_recovered /
   extents_filled|pending|released`。

> 实现中曾有一个真实的恢复缺陷：重放每条 `reserved` 时按当时的中间 hwm
> `ftruncate`，会把后续预留已写入的更高偏移数据**收缩删除**（例如先预留
> 102B、后预留到 122B 且 [102,112) 已填，重放第一条时缩到 102 会丢掉
> 第二段数据）。修复方式是重放期间绝不收缩，全部事件重放后只做 extend
> 兜底。`test_restart_replays_wal_and_restores_everything` 守护该不变量。

崩溃语义：数据 `pwrite`+fsync 先于 WAL 提交；若崩溃发生在 WAL 提交前，
重启后该段仍是 `pending`，客户端用相同字节重发即可幂等补上；若 WAL
已提交，重启后状态与数据都在（数据偏移固定，可直接 `pread`）。

### 7.4 导出真实交付文件

- `FileService.export(fid, dest, holes=...)`（CLI `export --out`）：
  写临时文件 `.<name>.tmp-<pid>-<ns>` → `ftruncate(hwm)` → 逐段
  `pread` filled 区间并 `pwrite` → `fsync` → `os.replace` 原子交付。
  - `holes=zero`（默认）：对每个非 filled 区间**显式写零**，产出完全
    分配、内容确定的普通文件（`st_blocks` 占满）；
  - `holes=sparse`：只写 filled 区间，洞保留为文件系统稀疏洞
    （`st_size=hwm` 但 `st_blocks` 很小，读为零不占磁盘）；
  - `holes=error`：存在任何 pending/released 段时抛 `HoleError`(409)，
    调用方必须先补齐或显式选择容忍。
- HTTP `GET /v1/files/<fid>/export?holes=zero|sparse|error` 返回装配后的
  字节流（内存装配 `assemble`，稀疏模式在字节流中等同零填充；需要真正
  的稀疏文件请用 CLI/Python `export` 落盘），带
  `Content-Disposition: attachment` 与 `X-HWM/X-Sealed/X-Holes-Mode`。
- 服务自身的 `root/data/<fid>.dat` 始终是真实文件，测试直接用
  `os.pread` 校验过字节与稀疏块数。

---

## 8. 并发与慢客户端隔离

```
客户端 A（慢 body，如慢速 HTTP 上传 1000B 只发了 10B）
  └─ 连接线程 A：阻塞在 rfile.read(Content-Length)  ← 不持有任何 FileState 锁
客户端 B（正常上传文件 B 的 3 段）
  └─ 连接线程 B：read body → FileService.reserve/write_segment
                   └─ 短暂注册表锁查 fid → 文件 B 自己的 RLock
                      → pwrite/fsync + WAL 追加（WAL 独立锁）→ notify
```

- `ThreadingHTTPServer(daemon_threads=True, allow_reuse_address=True)`：
  每个 TCP 连接一个线程；HTTP/1.1 keep-alive 也在该线程内循环处理。
- 锁粒度：**每文件一把 `RLock` + 绑定同一把锁的 `Condition`**，同文件
  的状态迁移与读串行；不同文件的操作互不阻塞。
- 全局 `_registry_lock` 只在 `_files/_rid_index` 查建时持有；WAL 用
  独立 `threading.Lock` 保护追加。
- 读的 `wait` 通过 `Condition.wait` 释放文件锁，不会挡住同文件的写提交。
- 客户端侧 `Client` 持有一个 `ThreadPoolExecutor`：段写在工作线程发起，
  主线程用 `future.result(timeout=remaining)` 实现整组预算；超时后
  future **不被 cancel**（也无法安全取消已在服务端执行的写），这正是
  “超时→查询已填范围→幂等补写”的现实基础。

实测隔离证据（`test_slow_client_on_one_file_does_not_block_another` 与
demo 第 6 节，真实 loopback TCP）：对文件 A 的 1000B 段用裸 socket 只
发 10B 并 sleep 0.3s 以上模拟慢 body；同一时间用 `HttpClient` 对文件 B
完成创建 + 3 段上传，耗时约 0.05–0.6s（断言阈值 3s）；之后补完 A 的
990B，服务端返回含 `crc32` 的 Ack，A 的状态为
`filled_ranges=[[0,1000]]`。16 个 worker × 8 段 × 64B 的跨文件/同文件
乱序并发写测试在最后 `assemble` 时逐字节校验通过。

---

## 9. HTTP API

所有请求/响应（除段写入与 `raw=1` 读取/export 外）都是
`application/json; charset=utf-8`；错误体统一为
`{"error": "<message>", "type": "<ExceptionName>"}`。

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/healthz` | 健康检查 → `{"ok":true,"service":"smallfile"}` |
| GET | `/` 或 `/v1` | 端点索引 |
| GET | `/v1/files` | 列出文件 → `{"files":[FileInfo...]}` |
| POST | `/v1/files` | 创建文件，body `{"name": "..."}`（name 可省）→ 201 `FileInfo` |
| GET | `/v1/files/<fid>` | 文件完整状态：hwm/sealed/全部 extents/全部 reservations/backing 路径/恢复报告 |
| POST | `/v1/files/<fid>/reserve` | 预留，body `{"segments":[l0,l1,...]}` 或 `{"length":N}` → 201 `ReservationView` |
| POST | `/v1/files/<fid>/seal` | 封存文件 → `FileInfo`；封存后预留返回 409 |
| GET | `/v1/files/<fid>/status` | 同上文件状态 |
| GET | `/v1/files/<fid>/read` | 读：`offset`、`length`、`mode=ordered\|sparse`、`wait_ms`；默认 JSON（chunks 内 `data_b64`），`raw=1` 返回字节 + `X-Read-*` 头 |
| GET | `/v1/files/<fid>/export` | 下载装配文件：`holes=zero\|sparse\|error` |
| GET | `/v1/reservations/<rid>` | 预留视图：filled/pending/released ranges |
| POST | `/v1/reservations/<rid>/cancel` | 取消（只释放 pending 段）→ `CancelResult` |
| PUT | `/v1/reservations/<rid>/segments/<i>` | 段体为**原始字节**（`Content-Type: application/octet-stream`），可选 `?crc=<预期crc32>` → `Ack` |

状态码：`400` 参数/JSON/长度错误（`BadRequestError`）；`404` fid/rid
不存在；`409` 封存后预留、rid 冲突、段内容冲突、写已释放段
（`ReservationCanceledError`）、导出遇洞（`HoleError`）；`408` 客户端
预算超时映射（客户端侧）；`500` 兜底（单连接异常不会拖垮进程）；
`405` 方法不允许。

### curl 完整工作流（已在本机验证）

```bash
python3 main.py serve --root /tmp/sf-curl --port 8765 --verbose &
BASE=http://127.0.0.1:8765

curl -s $BASE/healthz

FID=$(curl -s -X POST $BASE/v1/files -H 'Content-Type: application/json' \
      -d '{"name":"curl-smoke"}' | python3 -c 'import sys,json;print(json.load(sys.stdin)["fid"])')

RID=$(curl -s -X POST $BASE/v1/files/$FID/reserve -H 'Content-Type: application/json' \
      -d '{"segments":[5,7]}' | python3 -c 'import sys,json;print(json.load(sys.stdin)["rid"])')
# → segments: [0,5) 与 [5,12)

printf 'hello'   | curl -s -X PUT --data-binary @- "$BASE/v1/reservations/$RID/segments/0"
printf 'world!!' | curl -s -X PUT --data-binary @- "$BASE/v1/reservations/$RID/segments/1"

curl -s "$BASE/v1/reservations/$RID"          # filled_ranges=[[0,5],[5,12]]

# 未封存：即使全填，ordered 原始读也是 X-Read-Status: open_end / X-EOF: 0
curl -s -D - "$BASE/v1/files/$FID/read?mode=ordered&raw=1" -o /tmp/read.bin \
     | grep -iE 'X-Read-Status|X-EOF|X-Next-Offset'
cat /tmp/read.bin                            # helloworld!!

curl -s -X POST $BASE/v1/files/$FID/seal     # 封存
curl -s -D - "$BASE/v1/files/$FID/read?mode=ordered&raw=1" -o /tmp/delivered.bin \
     | grep -iE 'X-Read-Status|X-EOF'          # X-Read-Status: eof / X-EOF: 1
cmp /tmp/read.bin /tmp/delivered.bin

curl -s "$BASE/v1/files/$FID/export?holes=zero" -o /tmp/export.bin
```

---

## 10. Python 客户端：超时查询与幂等补写

`smallfile.client` 提供与传输无关的 `Client`：`HttpTransport`（urllib，
无第三方依赖）或 `InProcessTransport`（直接调 `FileService`，测试/嵌入）。

```python
from smallfile import HttpClient

segments = [b"AAAAAAAA", b"BBBBBBBBBB", b"CCCCCCCCCCCC"]

with HttpClient("http://127.0.0.1:8765", timeout=15) as c:
    f = c.create_file("quarter-report.bin")
    fid = f["fid"]

    # upload = 预留 + 逐段点写；timeout 是整组等待预算
    outcome = c.upload(fid, segments, timeout=2.0)

    if outcome.timed_out:
        # 服务端可能仍在完成超时的那段 —— 先查真实已填范围
        print("已填:", outcome.filled_ranges())    # 例如 [[0,8]]
        print("待决:", outcome.pending_ranges())   # 例如 [[8,18],[18,30]]
        # 幂等补写：自动跳过 filled、跳过 released，只写 pending 段
        outcome = c.fill_missing(outcome.rid, segments, timeout=30)

    c.seal(fid)

    # 两种索引语义
    ordered = c.read(fid, mode="ordered")
    sparse  = c.read(fid, mode="sparse")
    print(ordered["status"], ordered["eof"])     # 封存后且全填 → "eof", True
    print(sparse["holes"])                       # 洞清单（如有）
```

`UploadOutcome` 字段：`rid / fid / reservation / completed_indices /
timed_out / status / error`，方法 `ok`、`filled_ranges()`、
`pending_ranges()`、`to_dict()`。超时在客户端表现为
`TransportTimeout`（HTTP 408 或 socket 超时），但 `upload` 把它转成
**带状态的结果**而不是异常——因为“请求超时”在本系统里是一种需要查询
的中间状态。

进程内用法（`examples/demo.py` 与全部服务级测试使用）：

```python
from smallfile import FileService, Client, InProcessTransport

svc = FileService("/tmp/store")
client = Client(InProcessTransport(svc))
# 或 Client.inprocess(svc) / Client.connect_http("http://...")
...
client.close()   # 关闭客户端线程池（不会关闭 svc）
svc.close()      # 关闭 WAL 与所有 DataFile
```

---

## 11. 命令行

入口 `python3 main.py <command>`（或 `python3 -m smallfile.cli ...`）。
`--root` 放在子命令**前后都可以**（默认 `./sfdata`）；所有数据命令都直接
操作同一套持久化，因此 CLI 与 HTTP 服务可以交替使用同一状态目录（已由
`tests/test_cli.py` 子进程用例与本机 curl+CLI 交叉验证）。

```bash
python3 main.py --root /tmp/store create --name report.bin
python3 main.py --root /tmp/store list
python3 main.py --root /tmp/store reserve f_xxxx --segments 8,10,12,14
#   也可 --length 100（单段）或 --rid r_custom
python3 main.py --root /tmp/store put r_xxxx 0 --data AAAAAAAA
python3 main.py --root /tmp/store put r_xxxx 1 --infile seg1.bin --crc 123456
#   不给 --data/--infile 时从 stdin 读原始字节
python3 main.py --root /tmp/store status r_xxxx
python3 main.py --root /tmp/store file-status f_xxxx
python3 main.py --root /tmp/store cancel r_xxxx
python3 main.py --root /tmp/store read f_xxxx --mode sparse --wait 2 --raw \
        > out.bin 2> meta.txt        # 字节走 stdout，边界元信息走 stderr
python3 main.py --root /tmp/store seal f_xxxx
python3 main.py --root /tmp/store export f_xxxx --out delivered.bin --holes zero
python3 main.py --root /tmp/store recovery     # WAL 恢复报告
python3 main.py bench --n 4000 --seg-len 4096  # 基准 JSON（完整报告用 bench 脚本）
python3 main.py demo                           # 运行 examples/demo.py
```

CLI 成功输出 JSON 到 stdout；`ServiceError` 输出
`{"error": ..., "type": ...}` 到 stderr 并以退出码 1 结束。

---

## 12. 测试与演示

### 12.1 自动化测试（26 个，全部通过）

```bash
./run_tests.sh                       # = python3 -m unittest discover -s tests -t .
```

最近一次在本仓库（Python 3.11.2，Linux）运行结果：

```
..........................
----------------------------------------------------------------------
Ran 26 tests in 9.741s

OK
```

覆盖矩阵：

- **`test_service.py`（10）**：预留分区与偏移单调/校验；乱序写 + 幂等
  重试 + crc 冲突；超时→查询→放行→补写全流程；取消只释放 pending；
  pending 洞不是 EOF（含 wait 唤醒与 seal 后 EOF）；ordered 停首洞 /
  sparse 绕洞；hwm tail follow；导出真实文件；16 worker × 8 段并发。
- **`test_recovery.py`（3）**：两轮预留（含 pending/released 混合）重启
  后事件计数、范围视图、数据、读取状态全部恢复；撕裂半行被截断且旧状态
  完好、再次扫描干净；backing 文件是真实稀疏文件（`st_size=8192` 而
  `st_blocks*512 < 8192*2`）。
- **`test_http.py`（4）**：健康检查 + 上传/查询/读取头/Base64/seal/
  raw/export 全链路；404/409 错误码；真实慢 socket 隔离；
  `FakeSlowUpstream`（假 HTTP 服务器）上 `HttpClient.upload(timeout=0.4)`
  返回 `timed_out` 且 `filled_ranges()==[[0,50]]`。
- **`test_index.py`（6）**：二分边界语义；全填两索引交付一致且 visits=n；
  early_hole ordered 停在 100B 前缀而 sparse 跨洞；强制 released 洞的
  ordered→gap；带 offset/length 的区间扫描；基准冒烟报告结构。
- **`test_cli.py`（3）**：`build_parser` 两种 `--root` 位置 + SUPPRESS
  默认；子进程验证 `--root` 真正落位（`wal.log`/`data/` 在指定目录）且
  root 在子命令后 `list/recovery` 可见；完整 CLI 链路
  create→reserve→put×2→status→sparse read(base64)→export 字节一致→
  recovery=4 事件→seal→ordered read `status=eof,eof=true`。

### 12.2 端到端演示

```bash
python3 examples/demo.py
```

脚本在临时目录中顺序演示 8 节：①预留区间坐标；②第 0 段成功、第 1 段
被 `BlockingTransport` 阻塞导致 0.4s 预算超时；③查询 filled/pending
范围、放行、`fill_missing` 幂等补齐、装配一致；④三segments 中越洞写
后段，ordered 报 pending 只给前缀、sparse 给两块 + 洞清单，后台填洞后
`wait` 读全，seal 后真 EOF；⑤取消保留已填段、释放两个未填段，写已释放
段被拒，ordered=gap / sparse 双洞；⑥真实 HTTP + 裸慢 socket 证明隔离；
⑦zero/sparse 导出与 backing 文件统计，关闭重开 `FileService` 核对
16 事件/8 filled/2 released/3 文件，追加撕裂半行后重开验证截断 55B；
⑧n=800 索引对比并打印文本表。最后输出 `DEMO OK`（最近一次经
`python3 main.py demo` 运行退出码 0）。

---

## 13. 设计取舍与边界

- **单进程、零依赖、线程模型**：面向评测/嵌入式与中小规模部署；
  `ThreadingHTTPServer` + 每文件锁足以验证全部语义。多进程/多机共享
  同一根目录不在范围内（WAL 追加与 DataFile 不做跨进程文件锁协调；
  同一时刻应只有一个服务进程打开一个 root）。
- **WAL 只追加、无快照/压缩**：日志随事件数增长；恢复时间与日志长度
  线性。生产化可加 periodic snapshot + WAL 截断（事件模型已使快照
  重建直接）。
- **地址空间只增不重用**：取消的区间成为永久决定洞而非回收复用——这是
  “取消只释放未决定部分”和偏移可作为稳定坐标的直接推论，也正是有洞
  索引存在的意义。
- **`wait` 是协作式短轮询 + Condition**：最大等待由调用方给定，
  内部 0.25s 重估保证状态映射与超时精确；没有服务端推送（SSE/WebSocket）。
- **基准数据面在内存**：为了纯粹比较索引算法成本而隔离 `pread`；计数
  指标（访问/比较/读次数）对真实 I/O 同样成立，墙钟在真实磁盘上会被
  I/O 放大但排序结论不变（ordered 的小前缀读取在洞口场景反而更少 I/O）。
- 安全方面：服务默认绑定 `127.0.0.1`；没有鉴权/ TLS；`export` 的
  `Content-Disposition` 文件名来自用户提供的 `name`（仅用于展示头），
  落盘路径由调用方在 CLI/Python 侧指定。

---

*实现位于 `smallfile/`，基准结果由 `bench/compare_read_cost.py` 生成；
如需调整基准规模：`python3 bench/compare_read_cost.py --n 16000 --seg-len 4096`。*
