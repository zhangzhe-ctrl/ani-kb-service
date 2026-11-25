#!/usr/bin/env python3
"""rag-engine Dockerfile / 依赖钉死门禁（RAG-SPLIT-P3，ADR 0001 阶段 3）。

两项断言，均为 rag 镜像可发布性的前置条件：

1. `Dockerfile` 的 `EXPOSE` 必须仍是 `8001 50052`（FastAPI /health + gRPC，
   部署侧 kb `rag_engine_grpc_addr` 与服务发现按此端口寻址）。
2. `requirements.txt` 每条依赖必须 `==` 精确钉死（承接 #002 / ADR §二-R4
   "requirements 全钉死"），禁止 `>=` / `~=` / 无版本，避免镜像内容漂移。

不 import app.*、不依赖第三方包。

用法：
    python scripts/validate_dockerfile.py   # exit 0 = 通过，1 = 违约
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

_RAG_ROOT = Path(__file__).resolve().parents[1]
_DOCKERFILE = _RAG_ROOT / "Dockerfile"
_REQUIREMENTS = _RAG_ROOT / "requirements.txt"

_EXPECTED_PORTS = ["8001", "50052"]
_PINNED_RE = re.compile(r"^[A-Za-z0-9._-]+\[[A-Za-z0-9,._-]+\]==\S+$|^[A-Za-z0-9._-]+==\S+$")


def _check_expose(errors: list[str]) -> None:
    if not _DOCKERFILE.is_file():
        errors.append(f"Dockerfile 缺失: {_DOCKERFILE}")
        return
    ports: list[str] = []
    for line in _DOCKERFILE.read_text(encoding="utf-8").splitlines():
        if line.strip().upper().startswith("EXPOSE"):
            ports.extend(line.split()[1:])
    if ports != _EXPECTED_PORTS:
        errors.append(f"Dockerfile EXPOSE 必须为 {' '.join(_EXPECTED_PORTS)}，实际 {ports or '（无）'}")


def _check_requirements(errors: list[str]) -> None:
    if not _REQUIREMENTS.is_file():
        errors.append(f"requirements.txt 缺失: {_REQUIREMENTS}")
        return
    for lineno, raw in enumerate(_REQUIREMENTS.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        if not _PINNED_RE.match(line):
            errors.append(f"requirements.txt L{lineno} 未精确钉死: {line}")


def main() -> int:
    errors: list[str] = []
    _check_expose(errors)
    _check_requirements(errors)

    if errors:
        for message in errors:
            print(f"::error::{message}", file=sys.stderr)
        return 1

    print("✅ Dockerfile valid（EXPOSE 8001 50052，requirements 全钉死）")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
