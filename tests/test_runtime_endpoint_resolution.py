"""Tests for the consumer-side inference service id resolution.

Covers the five-level precedence shared with the gRPC server
(kb-inference-migration-plan §一-5) plus ``resolve_runtime_endpoint``'s
fail-loud contract: a configured resolver that cannot resolve must raise so
the run fails with a locatable reason instead of passing an empty endpoint to
rag-engine.
"""
import os
import sys
from contextlib import asynccontextmanager

import pytest

_SERVICE_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, _SERVICE_ROOT)
sys.path.insert(0, os.path.join(_SERVICE_ROOT, "app", "generated"))

from app.consumers.runtime_endpoint import (
    RuntimeEndpointResolutionError,
    resolve_inference_service_id,
    resolve_runtime_endpoint,
)
from app.inference_service.client import ResolvedEndpoint

TENANT_ID = "11111111-1111-1111-1111-111111111111"
EMBED_SVC_ID = "aaaaaaaa-0000-0000-0000-00000000e3d0"
CHAT_SVC_ID = "aaaaaaaa-0000-0000-0000-00000000c4a7"
REQ_SVC_ID = "bbbbbbbb-0000-0000-0000-00000000c4a8"
MAPPED_SVC_ID = "cccccccc-0000-0000-0000-000000000e01"


class _MappingConn:
    """Minimal connection for the ``kb_inference_service_mapping`` lookup."""

    def __init__(self, mapping: dict[str, str] | None = None):
        self._mapping = mapping or {}
        self.lookups: list[str] = []

    @asynccontextmanager
    async def transaction(self):
        yield

    async def fetchval(self, sql, *args):
        model = str(args[-1])
        self.lookups.append(model)
        return self._mapping.get(model)


# ── level 1: message-carried UUID ────────────────────────────────────────────


@pytest.mark.asyncio
async def test_explicit_id_wins_over_everything():
    conn = _MappingConn({"bge-m3": MAPPED_SVC_ID})
    kb_row = {
        "default_embedding_service_id": EMBED_SVC_ID,
        "embedding_model": "bge-m3",
    }

    resolved = await resolve_inference_service_id(
        conn,
        tenant_id=TENANT_ID,
        explicit_id=REQ_SVC_ID,
        kb_row=kb_row,
        role="embedding",
        env_fallback="dddddddd-0000-0000-0000-00000000ffff",
    )

    assert resolved == REQ_SVC_ID
    assert conn.lookups == []


@pytest.mark.asyncio
async def test_explicit_id_is_whitespace_trimmed():
    resolved = await resolve_inference_service_id(
        None,
        tenant_id=TENANT_ID,
        explicit_id=f"  {REQ_SVC_ID} ",
        kb_row=None,
        role="chat",
    )

    assert resolved == REQ_SVC_ID


# ── level 2: KB new column ───────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_kb_new_column_used_before_legacy_mapping():
    conn = _MappingConn({"bge-m3": MAPPED_SVC_ID})
    kb_row = {
        "default_embedding_service_id": EMBED_SVC_ID,
        "embedding_model": "bge-m3",
    }

    resolved = await resolve_inference_service_id(
        conn, tenant_id=TENANT_ID, explicit_id="", kb_row=kb_row, role="embedding",
    )

    assert resolved == EMBED_SVC_ID
    assert conn.lookups == []


@pytest.mark.asyncio
async def test_chat_role_reads_chat_column():
    kb_row = {
        "default_chat_service_id": CHAT_SVC_ID,
        "default_embedding_service_id": EMBED_SVC_ID,
    }

    resolved = await resolve_inference_service_id(
        None, tenant_id=TENANT_ID, explicit_id="", kb_row=kb_row, role="chat",
    )

    assert resolved == CHAT_SVC_ID


# ── level 3: KB legacy model name → mapping table ────────────────────────────


@pytest.mark.asyncio
async def test_legacy_embedding_model_mapped():
    conn = _MappingConn({"bge-m3": MAPPED_SVC_ID})
    kb_row = {"default_embedding_service_id": None, "embedding_model": "bge-m3"}

    resolved = await resolve_inference_service_id(
        conn, tenant_id=TENANT_ID, explicit_id="", kb_row=kb_row, role="embedding",
    )

    assert resolved == MAPPED_SVC_ID
    assert conn.lookups == ["bge-m3"]


@pytest.mark.asyncio
async def test_legacy_chat_model_uses_default_inference_service_column():
    conn = _MappingConn({"qwen2.5-7b": MAPPED_SVC_ID})
    kb_row = {"default_inference_service": "qwen2.5-7b"}

    resolved = await resolve_inference_service_id(
        conn, tenant_id=TENANT_ID, explicit_id="", kb_row=kb_row, role="chat",
    )

    assert resolved == MAPPED_SVC_ID
    assert conn.lookups == ["qwen2.5-7b"]


# ── level 4: env fallback ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_env_fallback_used_when_kb_row_unset():
    conn = _MappingConn()

    resolved = await resolve_inference_service_id(
        conn,
        tenant_id=TENANT_ID,
        explicit_id="",
        kb_row={},
        role="embedding",
        env_fallback=f"  {EMBED_SVC_ID} ",
    )

    assert resolved == EMBED_SVC_ID


# ── level 5: explicit failure, never a silent model switch ──────────────────


@pytest.mark.asyncio
async def test_unmapped_legacy_model_raises_with_actionable_reason():
    conn = _MappingConn()  # 映射表没有该模型
    kb_row = {"embedding_model": "bge-m3"}

    with pytest.raises(RuntimeEndpointResolutionError) as exc:
        await resolve_inference_service_id(
            conn, tenant_id=TENANT_ID, explicit_id="", kb_row=kb_row,
            role="embedding",
        )

    message = str(exc.value)
    assert "cannot resolve inference runtime endpoint" in message
    assert "no inference service id mapped for legacy embedding model 'bge-m3'" in message
    assert "backfill tool" in message


@pytest.mark.asyncio
async def test_nothing_configured_raises_reason():
    with pytest.raises(RuntimeEndpointResolutionError) as exc:
        await resolve_inference_service_id(
            None, tenant_id=TENANT_ID, explicit_id="", kb_row={}, role="chat",
        )

    assert "no chat inference service id configured" in str(exc.value)


# ── resolve_runtime_endpoint ────────────────────────────────────────────────


class _FakeResolver:
    def __init__(self, *, error: BaseException | None = None):
        self._error = error
        self.calls: list[tuple[str, str]] = []

    async def resolve_endpoint(self, *, inference_service_id, tenant_id):
        self.calls.append((inference_service_id, tenant_id))
        if self._error is not None:
            raise self._error
        return ResolvedEndpoint(
            base_url="http://ani-inference:8000/v1",
            served_model_name="qwen2.5-7b",
            inference_service_id=inference_service_id,
            model_version_id="mv-1",
        )


@pytest.mark.asyncio
async def test_resolve_runtime_endpoint_returns_none_without_client():
    assert await resolve_runtime_endpoint(
        None, tenant_id=TENANT_ID, inference_service_id=CHAT_SVC_ID, component="test",
    ) is None


@pytest.mark.asyncio
async def test_resolve_runtime_endpoint_returns_none_for_empty_id():
    client = _FakeResolver()

    assert await resolve_runtime_endpoint(
        client, tenant_id=TENANT_ID, inference_service_id="", component="test",
    ) is None
    assert client.calls == []


@pytest.mark.asyncio
async def test_resolve_runtime_endpoint_passes_through_snapshot():
    client = _FakeResolver()

    resolved = await resolve_runtime_endpoint(
        client, tenant_id=TENANT_ID, inference_service_id=CHAT_SVC_ID,
        component="test",
    )

    assert resolved.served_model_name == "qwen2.5-7b"
    assert client.calls == [(CHAT_SVC_ID, TENANT_ID)]


@pytest.mark.asyncio
async def test_resolve_runtime_endpoint_wraps_resolver_failure():
    client = _FakeResolver(error=RuntimeError("no published service"))

    with pytest.raises(RuntimeEndpointResolutionError) as exc:
        await resolve_runtime_endpoint(
            client, tenant_id=TENANT_ID, inference_service_id=CHAT_SVC_ID,
            component="test",
        )

    message = str(exc.value)
    assert f"service {CHAT_SVC_ID!r}" in message
    assert "no published service" in message
    assert exc.value.inference_service_id == CHAT_SVC_ID
    assert isinstance(exc.value.__cause__, RuntimeError)
