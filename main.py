#!/usr/bin/env python3
"""仓库根入口：``python3 main.py <command>``（等价于 ``python -m smallfile.cli``）。"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from smallfile.cli import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
