#!/usr/bin/env bash
# 运行全部单元/集成测试（stdlib unittest，无需第三方依赖）。
set -euo pipefail
cd "$(dirname "$0")"
python3 -m unittest discover -s tests -t . "$@"
