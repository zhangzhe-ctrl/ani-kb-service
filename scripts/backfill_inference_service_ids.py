#!/usr/bin/env python3
"""旧模型名 → 推理服务版本 UUID 的幂等回填工具（kb-inference-migration-plan §一-4）。

背景：迁移后 kb-service 的五个模型调用入口（Query / Query 流式 / Retrieve /
parse_consumer / rebuild_consumer）一律消费 ``inference_service_id``（版本
UUID）并调真实 Inference 控制面 ``ResolveInternalEndpoint`` 解析运行地址。
升级前已存在的 KB 行只有旧模型名列（``embedding_model`` /
``default_inference_service``），必须先把它们回填成 UUID，否则旧数据上的
Query/解析会以"无法解析"失败（有意为之：失败即报错，不静默换模型）。

用法::

    # 预演（只读，不写库）
    python scripts/backfill_inference_service_ids.py --dry-run \\
        --default-embedding-service-id <UUID> --default-chat-service-id <UUID>

    # 正式回填（逐租户真实解析 → 写新列 + 映射表，并探测 embedding 维度）
    python scripts/backfill_inference_service_ids.py \\
        --default-embedding-service-id <UUID> --default-chat-service-id <UUID> \\
        --report backfill-report.json

    # 回滚前：把新 chat 列回写旧列（旧版镜像读 old 列）
    python scripts/backfill_inference_service_ids.py --rollback-rewrite

输入来源（必填其一，否则对应角色不处理并计入报告）：
  - ``--default-embedding-service-id`` / ``--default-chat-service-id``；
  - ``--model-map mapping.json``：``[{"tenant_id": "...", "served_model_name":
    "...", "inference_service_id": "..."}]``，按租户 + 模型名精确匹配（多租户
    部署的正确用法；``tenant_id`` 省略表示适用所有租户）。

为什么需要"模型名 → UUID"的输入：Inference 合同只有
``ResolveInternalEndpoint(inference_service_id)``（正向解析），没有"按模型名
列服务"的反向查询。本工具因此不猜版本：只解析运维显式给出的候选 UUID，并核对
resolver 返回的 ``served_model_name`` 与 KB 旧列是否一致，不一致即记失败。

写库内容（migration 015 的表与列）：
  - ``knowledge_bases.default_embedding_service_id`` / ``default_chat_service_id``；
  - ``kb_inference_service_mapping(tenant_id, served_model_name) → id + model_version_id``。

``needs_rebuild``：新 embedding 服务的实测维度与现有 Milvus collection 维度
不一致时标记（维度在 collection 建库时固定）。工具**不自动重建**，由用户显式
触发 rebuild。

回滚缺口（文档同样标注）：旧版镜像的 embedding 模型只来自
``KB_EMBEDDING_MODEL`` 环境变量，KB 行里没有 embedding 模型旧列可回写，因此
``--rollback-rewrite`` 只回写 chat 侧。
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import asyncpg  # noqa: E402

from app.core.config import settings  # noqa: E402
from app.inference_service.client import (  # noqa: E402
    InferenceServiceClientError,
    InferenceServiceGRPCClient,
)
from app.rag_engine.client import RagEngineGRPCClient  # noqa: E402
from app.vector_store.milvus_client import normalize_milvus_uri  # noqa: E402

_SELECT_KBS = """
    SELECT tenant_id, id, name,
           embedding_model, default_inference_service,
           default_chat_service_id, default_embedding_service_id,
           vector_store_id
      FROM knowledge_bases
     WHERE status <> 'deleted'
       AND ($1::uuid IS NULL OR tenant_id = $1::uuid)
     ORDER BY tenant_id, created_at
"""

_UPDATE_CHAT_COLUMN = """
    UPDATE knowledge_bases
       SET default_chat_service_id = $3, updated_at = now()
     WHERE tenant_id = $1 AND id = $2
"""

_UPDATE_EMBEDDING_COLUMN = """
    UPDATE knowledge_bases
       SET default_embedding_service_id = $3, updated_at = now()
     WHERE tenant_id = $1 AND id = $2
"""

_UPSERT_MAPPING = """
    INSERT INTO kb_inference_service_mapping
        (tenant_id, served_model_name, inference_service_id, model_version_id, resolved_at)
    VALUES ($1, $2, $3, $4, now())
    ON CONFLICT (tenant_id, served_model_name) DO UPDATE
       SET inference_service_id = EXCLUDED.inference_service_id,
           model_version_id = EXCLUDED.model_version_id,
           resolved_at = now()
"""

_SELECT_MAPPED_MODEL = """
    SELECT served_model_name
      FROM kb_inference_service_mapping
     WHERE tenant_id = $1 AND inference_service_id = $2
     LIMIT 1
"""

_UPDATE_LEGACY_CHAT = """
    UPDATE knowledge_bases
       SET default_inference_service = $3, updated_at = now()
     WHERE tenant_id = $1 AND id = $2
"""


@dataclass
class KbResult:
    tenant_id: str
    kb_id: str
    name: str
    chat: str = "skipped"
    embedding: str = "skipped"
    chat_service_id: str = ""
    embedding_service_id: str = ""
    embedding_dim: int = 0
    collection_dim: int = 0
    needs_rebuild: bool = False
    errors: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "tenant_id": self.tenant_id,
            "kb_id": self.kb_id,
            "name": self.name,
            "chat": self.chat,
            "embedding": self.embedding,
            "chat_service_id": self.chat_service_id,
            "embedding_service_id": self.embedding_service_id,
            "embedding_dim": self.embedding_dim,
            "collection_dim": self.collection_dim,
            "needs_rebuild": self.needs_rebuild,
            "errors": self.errors,
        }


class ModelMap:
    """运维显式给出的 ``(tenant, served_model_name) → inference_service_id``。"""

    def __init__(self, entries: list[dict[str, str]]):
        self._by_key: dict[tuple[str, str], str] = {}
        self._by_model: dict[str, str] = {}
        for entry in entries:
            model = str(entry.get("served_model_name") or "").strip()
            service_id = str(entry.get("inference_service_id") or "").strip()
            if not model or not service_id:
                raise SystemExit(
                    "model map entries require served_model_name and inference_service_id"
                )
            tenant = str(entry.get("tenant_id") or "").strip()
            if tenant:
                self._by_key[(tenant, model)] = service_id
            else:
                self._by_model[model] = service_id

    def lookup(self, tenant_id: str, served_model_name: str) -> str:
        return (
            self._by_key.get((tenant_id, served_model_name))
            or self._by_model.get(served_model_name)
            or ""
        )


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="回填 KB 推理服务版本 UUID（旧模型名 → inference_service_id）"
    )
    parser.add_argument("--tenant", default="", help="只处理该租户 UUID（默认全部）")
    parser.add_argument("--dry-run", action="store_true", help="只解析并输出报告，不写库")
    parser.add_argument(
        "--rollback-rewrite",
        action="store_true",
        help="回滚路径：把新 chat 列经映射表回写旧列 default_inference_service",
    )
    parser.add_argument("--model-map", default="", help="模型名→UUID 的 JSON 文件")
    parser.add_argument("--default-embedding-service-id", default="")
    parser.add_argument("--default-chat-service-id", default="")
    parser.add_argument("--report", default="", help="报告输出路径（JSON）")
    return parser.parse_args(argv)


def _load_model_map(path: str) -> ModelMap:
    if not path:
        return ModelMap([])
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        raise SystemExit("model map must be a JSON array")
    return ModelMap([e for e in raw if isinstance(e, dict)])


async def _resolve(
    client: InferenceServiceGRPCClient,
    *,
    tenant_id: str,
    service_id: str,
    expected_model: str,
    role: str,
) -> tuple[str, str, str]:
    """真实解析并核对 served_model_name。

    Returns ``(base_url, served_model_name, model_version_id)``。模型名不一致
    即报错——不把另一个模型写进 KB（不静默换模型）。
    """
    resolved = await client.resolve_endpoint(
        inference_service_id=service_id, tenant_id=tenant_id
    )
    served = resolved.served_model_name.strip()
    if expected_model and served and served != expected_model:
        raise InferenceServiceClientError(
            f"{role} service {service_id!r} serves {served!r}, "
            f"but the KB legacy {role} model is {expected_model!r}"
        )
    return resolved.base_url, served, resolved.model_version_id


async def _collection_dim(vector_store_id: str) -> int:
    """现有 Milvus collection 的向量维度；不存在或读取失败返回 0。"""
    if not vector_store_id:
        return 0
    try:
        from pymilvus import AsyncMilvusClient

        kwargs: dict[str, Any] = {"uri": normalize_milvus_uri(settings.milvus_addr)}
        if settings.milvus_token:
            kwargs["token"] = settings.milvus_token
        client = AsyncMilvusClient(**kwargs)
        try:
            if not await client.has_collection(vector_store_id):
                return 0
            description = await client.describe_collection(vector_store_id)
        finally:
            await client.close()
    except Exception:  # noqa: BLE001 — 维度比对是尽力而为，失败不阻断回填
        return 0
    for field in description.get("fields", []):
        if field.get("name") == "vector":
            params = field.get("params") or {}
            try:
                return int(params.get("dim") or 0)
            except (TypeError, ValueError):
                return 0
    return 0


async def _probe_dim(
    rag: RagEngineGRPCClient, *, base_url: str, served_model: str
) -> int:
    try:
        _, dim = await rag.embed(
            texts=["dimension probe"], model=served_model, runtime_endpoint=base_url
        )
        return int(dim)
    except Exception:  # noqa: BLE001 — 探测失败留 0，报告里体现
        return 0


async def _backfill_one(
    conn: asyncpg.Connection,
    *,
    row: dict[str, Any],
    client: InferenceServiceGRPCClient,
    rag: RagEngineGRPCClient,
    model_map: ModelMap,
    default_embedding_id: str,
    default_chat_id: str,
    dry_run: bool,
) -> KbResult:
    tenant_id = str(row["tenant_id"])
    result = KbResult(tenant_id=tenant_id, kb_id=str(row["id"]), name=row["name"])

    # ── embedding ───────────────────────────────────────────────────────────
    embedding_model = str(row["embedding_model"] or "").strip()
    current_embed_id = str(row["default_embedding_service_id"] or "").strip()
    embed_id = (
        current_embed_id
        or model_map.lookup(tenant_id, embedding_model)
        or default_embedding_id
    )
    if not embed_id:
        result.errors.append(
            "no embedding service id supplied for legacy model "
            f"{embedding_model!r} (pass --model-map or --default-embedding-service-id)"
        )
    else:
        try:
            base_url, served, version = await _resolve(
                client,
                tenant_id=tenant_id,
                service_id=embed_id,
                expected_model="" if current_embed_id else embedding_model,
                role="embedding",
            )
        except Exception as exc:  # noqa: BLE001 — 记入报告，留空不猜
            result.errors.append(f"embedding resolve failed: {exc}")
        else:
            result.embedding = "already_set" if current_embed_id else "mapped"
            result.embedding_service_id = embed_id
            if not dry_run:
                if not current_embed_id:
                    await conn.execute(
                        _UPDATE_EMBEDDING_COLUMN, row["tenant_id"], row["id"], embed_id
                    )
                await conn.execute(
                    _UPSERT_MAPPING,
                    row["tenant_id"],
                    served or embedding_model,
                    embed_id,
                    version or None,
                )
            result.embedding_dim = await _probe_dim(
                rag, base_url=base_url, served_model=served or embedding_model
            )
            result.collection_dim = await _collection_dim(
                str(row["vector_store_id"] or "")
            )
            if (
                result.embedding_dim > 0
                and result.collection_dim > 0
                and result.embedding_dim != result.collection_dim
            ):
                result.needs_rebuild = True

    # ── chat ────────────────────────────────────────────────────────────────
    legacy_chat = str(row["default_inference_service"] or "").strip()
    current_chat_id = str(row["default_chat_service_id"] or "").strip()
    chat_id = current_chat_id or model_map.lookup(tenant_id, legacy_chat) or default_chat_id
    if not chat_id:
        if legacy_chat:
            result.errors.append(
                "no chat service id supplied for legacy model "
                f"{legacy_chat!r} (pass --model-map or --default-chat-service-id)"
            )
    else:
        try:
            _, served, version = await _resolve(
                client,
                tenant_id=tenant_id,
                service_id=chat_id,
                expected_model="" if current_chat_id else legacy_chat,
                role="chat",
            )
        except Exception as exc:  # noqa: BLE001
            result.errors.append(f"chat resolve failed: {exc}")
        else:
            result.chat = "already_set" if current_chat_id else "mapped"
            result.chat_service_id = chat_id
            if not dry_run:
                if not current_chat_id:
                    await conn.execute(
                        _UPDATE_CHAT_COLUMN, row["tenant_id"], row["id"], chat_id
                    )
                if served or legacy_chat:
                    await conn.execute(
                        _UPSERT_MAPPING,
                        row["tenant_id"],
                        served or legacy_chat,
                        chat_id,
                        version or None,
                    )

    return result


async def _rollback_one(
    conn: asyncpg.Connection, *, row: dict[str, Any], dry_run: bool
) -> KbResult:
    tenant_id = str(row["tenant_id"])
    result = KbResult(tenant_id=tenant_id, kb_id=str(row["id"]), name=row["name"])
    chat_id = str(row["default_chat_service_id"] or "").strip()
    if not chat_id:
        result.errors.append("no default_chat_service_id to rewrite")
        return result
    legacy = await conn.fetchval(_SELECT_MAPPED_MODEL, row["tenant_id"], chat_id)
    if not legacy:
        result.errors.append(
            f"no mapping row for chat service {chat_id!r}; cannot restore "
            "default_inference_service (old image falls back to KB default)"
        )
        return result
    if not dry_run:
        await conn.execute(_UPDATE_LEGACY_CHAT, row["tenant_id"], row["id"], legacy)
    result.chat = "rewritten"
    result.chat_service_id = chat_id
    result.embedding = "env_only"
    result.errors.append(
        "embedding: old image has no embedding column; set KB_EMBEDDING_MODEL "
        "before rolling back"
    )
    return result


async def _run(args: argparse.Namespace) -> int:
    model_map = _load_model_map(args.model_map)
    default_embedding_id = (
        args.default_embedding_service_id or settings.kb_embedding_service_id
    ).strip()
    default_chat_id = (
        args.default_chat_service_id or settings.kb_chat_service_id
    ).strip()
    tenant_filter = args.tenant.strip() or None

    client = InferenceServiceGRPCClient(
        settings.inference_service_grpc_addr,
        tls_name=settings.inference_service_tls_name,
        cert_dir=settings.inference_mtls_cert_dir,
    )
    rag = RagEngineGRPCClient(settings.rag_engine_grpc_addr)
    pool = await asyncpg.create_pool(settings.database_url, min_size=1, max_size=4)
    results: list[KbResult] = []
    try:
        async with pool.acquire() as conn:
            rows = await conn.fetch(_SELECT_KBS, tenant_filter)
            for row in rows:
                async with conn.transaction():
                    if args.rollback_rewrite:
                        results.append(
                            await _rollback_one(conn, row=row, dry_run=args.dry_run)
                        )
                    else:
                        results.append(
                            await _backfill_one(
                                conn,
                                row=row,
                                client=client,
                                rag=rag,
                                model_map=model_map,
                                default_embedding_id=default_embedding_id,
                                default_chat_id=default_chat_id,
                                dry_run=args.dry_run,
                            )
                        )
    finally:
        await pool.close()
        await client.aclose()
        await rag.aclose()

    failed = [r for r in results if r.errors]
    needs_rebuild = [r for r in results if r.needs_rebuild]
    report = {
        "mode": "rollback-rewrite" if args.rollback_rewrite else "backfill",
        "dry_run": args.dry_run,
        "processed": len(results),
        "succeeded": len(results) - len(failed),
        "failed": len(failed),
        "needs_rebuild": len(needs_rebuild),
        "failure_list": [r.as_dict() for r in failed],
        "needs_rebuild_list": [r.as_dict() for r in needs_rebuild],
        "items": [r.as_dict() for r in results],
    }
    if args.report:
        Path(args.report).write_text(
            json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8"
        )
    print(
        f"{report['mode']}{' (dry-run)' if args.dry_run else ''}: "
        f"processed={report['processed']} succeeded={report['succeeded']} "
        f"failed={report['failed']} needs_rebuild={report['needs_rebuild']}"
    )
    for item in failed:
        print(f"  FAILED {item.kb_id} ({item.name}): {'; '.join(item.errors)}")
    for item in needs_rebuild:
        print(
            f"  NEEDS_REBUILD {item.kb_id} ({item.name}): collection_dim="
            f"{item.collection_dim} new_embedding_dim={item.embedding_dim}"
        )
    if args.report:
        print(f"report written to {args.report}")
    return 1 if failed else 0


def main(argv: list[str] | None = None) -> int:
    return asyncio.run(_run(_parse_args(argv)))


if __name__ == "__main__":
    raise SystemExit(main())
