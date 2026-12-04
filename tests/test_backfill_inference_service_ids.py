"""Tests for scripts/backfill_inference_service_ids.py.

The tool maps legacy model names on ``knowledge_bases`` to inference service
version UUIDs and writes both the new columns and
``kb_inference_service_mapping``. Every case here drives the script's pure
helpers with fakes — the DB, resolver and rag-engine are all stubbed, so no
infrastructure is required.

Covered (plan §一-10 "映射表回填工具（成功/失败/幂等）"):
  - already-set columns are left alone (idempotent re-run);
  - a legacy model resolved through the model map writes the column + mapping;
  - a served_model_name mismatch is reported as a failure and writes nothing;
  - no candidate id for a legacy model → explicit failure, no guess;
  - embedding dimension mismatch flags ``needs_rebuild`` (never auto-rebuilds);
  - ``--rollback-rewrite`` restores the legacy chat column from the mapping.
"""
import importlib.util
import os
import sys
from contextlib import asynccontextmanager
from pathlib import Path

import pytest

_SERVICE_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, _SERVICE_ROOT)
sys.path.insert(0, os.path.join(_SERVICE_ROOT, "app", "generated"))

_SCRIPT = Path(_SERVICE_ROOT) / "scripts" / "backfill_inference_service_ids.py"
_spec = importlib.util.spec_from_file_location("backfill_tool", _SCRIPT)
backfill = importlib.util.module_from_spec(_spec)
sys.modules["backfill_tool"] = backfill  # dataclass 需要模块已注册
_spec.loader.exec_module(backfill)

from app.inference_service.client import (  # noqa: E402
    InferenceServiceClientError,
    InferenceServiceNotFoundError,
    ResolvedEndpoint,
)

TENANT_ID = "11111111-1111-1111-1111-111111111111"
KB_ID = "22222222-2222-2222-2222-222222222222"
EMBED_SVC_ID = "aaaaaaaa-0000-0000-0000-00000000e3d0"
CHAT_SVC_ID = "aaaaaaaa-0000-0000-0000-00000000c4a7"


class _FakeResolver:
    def __init__(self, *, served: dict[str, str], errors: dict[str, Exception] | None = None):
        self._served = served
        self._errors = errors or {}
        self.calls: list[tuple[str, str]] = []

    async def resolve_endpoint(self, *, inference_service_id, tenant_id):
        self.calls.append((inference_service_id, tenant_id))
        if inference_service_id in self._errors:
            raise self._errors[inference_service_id]
        return ResolvedEndpoint(
            base_url="http://ani-inference:8000/v1",
            served_model_name=self._served.get(inference_service_id, "unknown"),
            inference_service_id=inference_service_id,
            model_version_id=f"mv-{inference_service_id[:8]}",
        )

    async def aclose(self):
        return None


class _FakeRag:
    def __init__(self, dim=1024):
        self._dim = dim

    async def embed(self, *, texts, model="", runtime_endpoint=""):
        return [[0.0] * self._dim], self._dim

    async def aclose(self):
        return None


class _FakeConn:
    """Records statements; serves a canned mapping row on demand."""

    def __init__(self, *, mapped_model: str | None = None):
        self.executes: list[tuple[str, tuple]] = []
        self._mapped_model = mapped_model

    @asynccontextmanager
    async def transaction(self):
        yield

    async def execute(self, sql, *args):
        self.executes.append((sql, args))
        return "UPDATE 1"

    async def fetchval(self, sql, *args):
        return self._mapped_model

    def statements(self, marker: str) -> list[tuple[str, tuple]]:
        return [(s, a) for s, a in self.executes if marker in s]


def _kb_row(**overrides):
    row = {
        "tenant_id": TENANT_ID,
        "id": KB_ID,
        "name": "kb-one",
        "embedding_model": "bge-m3",
        "default_inference_service": "qwen2.5-7b",
        "default_chat_service_id": None,
        "default_embedding_service_id": None,
        "vector_store_id": "kb_22222222222222222222222222222222",
    }
    row.update(overrides)
    return row


@pytest.fixture
def no_collection_dim(monkeypatch):
    """默认不连 Milvus：collection 维度按"不存在"处理。"""

    async def _zero(_vector_store_id):
        return 0

    monkeypatch.setattr(backfill, "_collection_dim", _zero)


async def _run_one(row, *, resolver, rag=None, model_map=None, dry_run=False):
    conn = _FakeConn()
    result = await backfill._backfill_one(
        conn,
        row=row,
        client=resolver,
        rag=rag or _FakeRag(),
        model_map=model_map or backfill.ModelMap([]),
        default_embedding_id=EMBED_SVC_ID,
        default_chat_id=CHAT_SVC_ID,
        dry_run=dry_run,
    )
    return conn, result


# ── success ─────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_backfill_maps_legacy_models_and_writes_mapping(no_collection_dim):
    resolver = _FakeResolver(
        served={EMBED_SVC_ID: "bge-m3", CHAT_SVC_ID: "qwen2.5-7b"}
    )

    conn, result = await _run_one(_kb_row(), resolver=resolver)

    assert result.errors == []
    assert result.chat == "mapped"
    assert result.embedding == "mapped"
    assert result.embedding_service_id == EMBED_SVC_ID
    assert result.chat_service_id == CHAT_SVC_ID
    assert result.needs_rebuild is False

    assert len(conn.statements("SET default_embedding_service_id")) == 1
    assert len(conn.statements("SET default_chat_service_id")) == 1
    mapping_calls = conn.statements("INTO kb_inference_service_mapping")
    assert len(mapping_calls) == 2
    assert {args[1] for _, args in mapping_calls} == {"bge-m3", "qwen2.5-7b"}


@pytest.mark.asyncio
async def test_backfill_is_idempotent_when_columns_already_set(no_collection_dim):
    """重跑：新列已有 UUID → 不再覆盖，也不做模型名核对（已核对过）。"""
    resolver = _FakeResolver(
        served={EMBED_SVC_ID: "bge-m3", CHAT_SVC_ID: "qwen2.5-7b"}
    )
    row = _kb_row(
        default_embedding_service_id=EMBED_SVC_ID,
        default_chat_service_id=CHAT_SVC_ID,
    )

    conn, result = await _run_one(row, resolver=resolver)

    assert result.embedding == "already_set"
    assert result.chat == "already_set"
    assert result.errors == []
    # 两个角色都只做了解析，写库语句仅 mapping upsert（列值不变）。
    assert conn.statements("SET default_chat_service_id") == []
    assert conn.statements("SET default_embedding_service_id") == []
    assert resolver.calls == [(EMBED_SVC_ID, TENANT_ID), (CHAT_SVC_ID, TENANT_ID)]


@pytest.mark.asyncio
async def test_dry_run_writes_nothing(no_collection_dim):
    resolver = _FakeResolver(
        served={EMBED_SVC_ID: "bge-m3", CHAT_SVC_ID: "qwen2.5-7b"}
    )

    conn, result = await _run_one(_kb_row(), resolver=resolver, dry_run=True)

    assert result.chat == "mapped"
    assert conn.executes == []


@pytest.mark.asyncio
async def test_model_map_overrides_default_service_id(no_collection_dim):
    mapped_id = "dddddddd-0000-0000-0000-0000000000aa"
    resolver = _FakeResolver(served={mapped_id: "bge-m3", CHAT_SVC_ID: "qwen2.5-7b"})
    model_map = backfill.ModelMap([
        {"tenant_id": TENANT_ID, "served_model_name": "bge-m3",
         "inference_service_id": mapped_id},
    ])

    _, result = await _run_one(_kb_row(), resolver=resolver, model_map=model_map)

    assert result.embedding_service_id == mapped_id


# ── failure paths (explicit, never a silent model switch) ───────────────────


@pytest.mark.asyncio
async def test_served_model_mismatch_is_a_failure_and_writes_nothing(no_collection_dim):
    """新旧模型名不一致 → 不写库（否则等于静默换模型）。"""
    resolver = _FakeResolver(
        served={EMBED_SVC_ID: "some-other-model", CHAT_SVC_ID: "qwen2.5-7b"}
    )

    conn, result = await _run_one(_kb_row(), resolver=resolver)

    assert any("but the KB legacy embedding model is 'bge-m3'" in e for e in result.errors)
    assert result.embedding == "skipped"
    assert conn.statements("SET default_embedding_service_id") == []


@pytest.mark.asyncio
async def test_resolution_error_is_reported_not_guessed(no_collection_dim):
    resolver = _FakeResolver(
        served={CHAT_SVC_ID: "qwen2.5-7b"},
        errors={EMBED_SVC_ID: InferenceServiceNotFoundError("no deployment")},
    )

    _, result = await _run_one(_kb_row(), resolver=resolver)

    assert any("embedding resolve failed" in e and "no deployment" in e
               for e in result.errors)
    assert result.embedding_service_id == ""


@pytest.mark.asyncio
async def test_missing_candidate_id_is_reported(no_collection_dim):
    resolver = _FakeResolver(served={})

    result = await backfill._backfill_one(
        _FakeConn(),
        row=_kb_row(),
        client=resolver,
        rag=_FakeRag(),
        model_map=backfill.ModelMap([]),
        default_embedding_id="",
        default_chat_id="",
        dry_run=False,
    )

    assert any("no embedding service id supplied" in e for e in result.errors)
    assert any("no chat service id supplied" in e for e in result.errors)
    assert resolver.calls == []


@pytest.mark.asyncio
async def test_client_error_message_is_surfaced(no_collection_dim):
    resolver = _FakeResolver(
        served={EMBED_SVC_ID: "bge-m3"},
        errors={CHAT_SVC_ID: InferenceServiceClientError("bad id")},
    )

    _, result = await _run_one(_kb_row(), resolver=resolver)

    assert any("chat resolve failed" in e and "bad id" in e for e in result.errors)


# ── dimension drift ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_dimension_mismatch_flags_needs_rebuild(monkeypatch):
    resolver = _FakeResolver(
        served={EMBED_SVC_ID: "bge-m3", CHAT_SVC_ID: "qwen2.5-7b"}
    )

    async def _old_dim(_vector_store_id):
        return 768  # 旧 collection 维度

    monkeypatch.setattr(backfill, "_collection_dim", _old_dim)

    conn, result = await _run_one(_kb_row(), resolver=resolver, rag=_FakeRag(dim=1024))

    assert result.embedding_dim == 1024
    assert result.collection_dim == 768
    assert result.needs_rebuild is True
    # 只标记，绝不自动重建 collection。
    assert conn.statements("recreate") == []


@pytest.mark.asyncio
async def test_dimension_match_does_not_flag(monkeypatch):
    resolver = _FakeResolver(
        served={EMBED_SVC_ID: "bge-m3", CHAT_SVC_ID: "qwen2.5-7b"}
    )

    async def _same_dim(_vector_store_id):
        return 1024

    monkeypatch.setattr(backfill, "_collection_dim", _same_dim)

    _, result = await _run_one(_kb_row(), resolver=resolver, rag=_FakeRag(dim=1024))

    assert result.needs_rebuild is False


# ── rollback ────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_rollback_rewrites_legacy_chat_column():
    conn = _FakeConn(mapped_model="qwen2.5-7b")
    row = _kb_row(default_chat_service_id=CHAT_SVC_ID)

    result = await backfill._rollback_one(conn, row=row, dry_run=False)

    assert result.chat == "rewritten"
    updates = conn.statements("SET default_inference_service")
    assert len(updates) == 1
    assert updates[0][1] == (TENANT_ID, KB_ID, "qwen2.5-7b")
    # 文档化缺口：embedding 旧列不存在，必须靠 KB_EMBEDDING_MODEL。
    assert any("KB_EMBEDDING_MODEL" in e for e in result.errors)


@pytest.mark.asyncio
async def test_rollback_without_mapping_fails_explicitly():
    conn = _FakeConn(mapped_model=None)
    row = _kb_row(default_chat_service_id=CHAT_SVC_ID)

    result = await backfill._rollback_one(conn, row=row, dry_run=False)

    assert result.chat == "skipped"
    assert any("no mapping row" in e for e in result.errors)
    assert conn.statements("SET default_inference_service") == []


@pytest.mark.asyncio
async def test_rollback_dry_run_writes_nothing():
    conn = _FakeConn(mapped_model="qwen2.5-7b")
    row = _kb_row(default_chat_service_id=CHAT_SVC_ID)

    result = await backfill._rollback_one(conn, row=row, dry_run=True)

    assert result.chat == "rewritten"
    assert conn.executes == []


# ── model map ───────────────────────────────────────────────────────────────


def test_model_map_prefers_tenant_specific_entry():
    m = backfill.ModelMap([
        {"served_model_name": "bge-m3", "inference_service_id": "global"},
        {"tenant_id": TENANT_ID, "served_model_name": "bge-m3",
         "inference_service_id": "tenant-specific"},
    ])

    assert m.lookup(TENANT_ID, "bge-m3") == "tenant-specific"
    assert m.lookup("other-tenant", "bge-m3") == "global"


def test_model_map_rejects_incomplete_entries():
    with pytest.raises(SystemExit):
        backfill.ModelMap([{"served_model_name": "bge-m3"}])
