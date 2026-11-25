#!/usr/bin/env python3
"""rag-engine proto pin 门禁（RAG-SPLIT-P3，ADR 0001 §二-R2）。

同仓双侧 sha256 比对：

    <kb 仓根>/proto/rag/v1/rag.proto        ← 真源（kb 维护）
    <kb 仓根>/rag-engine/app/grpc/rag.proto ← rag-engine 镜像副本

迁入同仓后不再依赖并排 monorepo 检出，因此本脚本可在独立仓独立运行，
不 import app.*、不依赖第三方包（仅 hashlib/pathlib）。

kb 侧 tests/test_proto_contract.py 的 rag.v1 pin 用例保留作双保险；
两者冲突时以真源 `proto/rag/v1/rag.proto` 为准。

用法：
    python scripts/validate_proto_pin.py      # exit 0 = 一致，1 = 缺失/漂移
"""
from __future__ import annotations

import hashlib
import sys
from pathlib import Path

_RAG_ROOT = Path(__file__).resolve().parents[1]
_REPO_ROOT = _RAG_ROOT.parent

_SOURCE = _REPO_ROOT / "proto" / "rag" / "v1" / "rag.proto"
_MIRROR = _RAG_ROOT / "app" / "grpc" / "rag.proto"


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main() -> int:
    missing = [str(p) for p in (_SOURCE, _MIRROR) if not p.is_file()]
    if missing:
        for path in missing:
            print(f"::error::proto pin 参与文件缺失: {path}", file=sys.stderr)
        return 1

    source_hash = _sha256(_SOURCE)
    mirror_hash = _sha256(_MIRROR)

    print(f"  source  {source_hash}  {_SOURCE}")
    print(f"  mirror  {mirror_hash}  {_MIRROR}")

    if source_hash != mirror_hash:
        print(
            "::error::rag.proto pin 漂移——rag-engine 副本必须与真源逐字节一致；"
            "请从 proto/rag/v1/rag.proto 重新生成/复制",
            file=sys.stderr,
        )
        return 1

    print(f"✅ proto pin valid (sha256 {source_hash[:8]}…)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
