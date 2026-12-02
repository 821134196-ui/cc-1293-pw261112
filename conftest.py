"""pytest 兼容配置：确保从仓库根导入 ``smallfile`` 与 ``bench``。

本项目测试全部基于标准库 ``unittest``，可直接运行：
    python3 -m unittest discover -s tests -t . -v
"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
