"""可追加小文件服务（pointwise-delivery）。

核心概念
--------
* 每个逻辑文件拥有单调增长的字节地址空间 ``[0, hwm)``。
* 客户端一次写入多段字节时，服务端为整组段分配一段**逻辑预留区间**，
  并把区间切分成与各段一一对应的 ``Extent``（逻辑段区间）。
* 段可以按任意顺序点式投递（pointwise delivery）：每段独立经历
  ``pending -> filled`` 或 ``pending -> released``。
* 未决定（pending）的洞口绝不能被读者当成 EOF；已取消（released）的洞口
  是“已决定的洞”。

模块划分
--------
- :mod:`smallfile.model`   领域模型与状态机
- :mod:`smallfile.wal`     追加式事件日志（CRC + 撕裂尾恢复）
- :mod:`smallfile.backend` 真实数据文件（pwrite/pread/fsync）
- :mod:`smallfile.index`   两种读取索引：保留顺序 vs 允许有洞
- :mod:`smallfile.service` 文件服务（预留/写段/查询/取消/读取/导出/恢复）
- :mod:`smallfile.client`   带超时与进度查询的客户端
- :mod:`smallfile.server`   基于 stdlib 的 HTTP/JSON 服务
- :mod:`smallfile.cli`     命令行入口
"""

from .model import (
    Ack,
    CancelResult,
    Chunk,
    ExportResult,
    FileInfo,
    Hole,
    ReadResult,
    ReadStatus,
    ReservationView,
    State,
    Extent,
    ServiceError,
    NotFoundError,
    ConflictError,
    BadRequestError,
    ReservationCanceledError,
    HoleError,
    TransportTimeout,
)
from .service import FileService
from .client import Client, HttpClient, HttpTransport, InProcessTransport, UploadOutcome

__all__ = [
    "FileService",
    "Client",
    "HttpClient",
    "HttpTransport",
    "InProcessTransport",
    "UploadOutcome",
    "State",
    "ReadStatus",
    "Extent",
    "Hole",
    "Chunk",
    "ReadResult",
    "Ack",
    "CancelResult",
    "ExportResult",
    "FileInfo",
    "ReservationView",
    "ServiceError",
    "NotFoundError",
    "ConflictError",
    "BadRequestError",
    "ReservationCanceledError",
    "HoleError",
    "TransportTimeout",
]

__version__ = "1.0.0"
