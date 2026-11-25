"""Tests for Embed RPC (RAG-REFACTOR-STEP-2 / Plan §2.3).

Validates: texts → vectors_flat + dimension + count. Does NOT require live
vLLM/Milvus — embedding model is mocked. Stubs in conftest.py.

R4-b (issue-004): ``runtime_endpoint`` is mandatory on every non-empty
request — a missing endpoint aborts with INVALID_ARGUMENT (no fallback).
"""
from __future__ import annotations

from unittest.mock import MagicMock

import grpc
import pytest
from app.grpc import rag_pb2 as rag_pb
from app.grpc.server import RagEngineServicer
from app.services.embed_rpc_service import EmbedRPCService

ENDPOINT = "http://inference-service.test:9104/v1"


class FakeContext:
    def __init__(self) -> None:
        self.aborted_code = None
        self.aborted_details = None

    async def abort(self, code, details):
        self.aborted_code = code
        self.aborted_details = details
        raise Exception(f"aborted: {code} {details}")  # noqa: TRY002


def _patch_model(monkeypatch, fake_model):
    monkeypatch.setattr(
        "app.services.embed_rpc_service.get_embed_model",
        lambda model="", runtime_endpoint="": fake_model,
    )


# ── EmbedRPCService ────────────────────────────────────────────────────────


def test_embed_rpc_service_empty():
    svc = EmbedRPCService()
    vectors, dim = svc.embed([])
    assert vectors == []
    assert dim == 0


def test_embed_rpc_service_with_texts(monkeypatch):
    """EmbedRPCService.embed calls get_embed_model().get_text_embedding_batch."""
    fake_model = MagicMock()
    fake_model.get_text_embedding_batch.return_value = [
        [0.1, 0.2, 0.3],
        [0.4, 0.5, 0.6],
    ]
    _patch_model(monkeypatch, fake_model)
    svc = EmbedRPCService()
    vectors, dim = svc.embed(["hello", "world"], runtime_endpoint=ENDPOINT)
    assert len(vectors) == 2
    assert dim == 3
    assert vectors[0] == [0.1, 0.2, 0.3]
    assert vectors[1] == [0.4, 0.5, 0.6]
    fake_model.get_text_embedding_batch.assert_called_once_with(["hello", "world"])


# ── Embed RPC via gRPC servicer ────────────────────────────────────────────


@pytest.mark.asyncio
async def test_embed_rpc_empty_texts():
    """Empty texts → empty response with dimension=0, count=0.

    An empty batch touches no endpoint, so it short-circuits before the
    R4-b endpoint check.
    """
    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.EmbedRequest(texts=[])
    resp = await servicer.Embed(req, ctx)
    assert ctx.aborted_code is None
    assert list(resp.vectors_flat) == []
    assert resp.dimension == 0
    assert resp.count == 0


@pytest.mark.asyncio
async def test_embed_rpc_returns_flat_vectors(monkeypatch):
    """texts → vectors_flat + dimension + count."""
    fake_model = MagicMock()
    fake_model.get_text_embedding_batch.return_value = [
        [1.0, 2.0, 3.0],
        [4.0, 5.0, 6.0],
    ]
    _patch_model(monkeypatch, fake_model)
    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.EmbedRequest(texts=["a", "b"], runtime_endpoint=ENDPOINT)
    resp = await servicer.Embed(req, ctx)
    assert ctx.aborted_code is None
    # Flattened: [1,2,3,4,5,6]
    assert list(resp.vectors_flat) == [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]
    assert resp.dimension == 3
    assert resp.count == 2


@pytest.mark.asyncio
async def test_embed_rpc_single_text(monkeypatch):
    """Single text → one vector, correct dimension."""
    fake_model = MagicMock()
    fake_model.get_text_embedding_batch.return_value = [[0.5, 0.6]]
    _patch_model(monkeypatch, fake_model)
    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.EmbedRequest(texts=["single"], runtime_endpoint=ENDPOINT)
    resp = await servicer.Embed(req, ctx)
    assert list(resp.vectors_flat) == pytest.approx([0.5, 0.6])
    assert resp.dimension == 2
    assert resp.count == 1


@pytest.mark.asyncio
async def test_embed_rpc_error_handling(monkeypatch):
    """Embed RPC error → INTERNAL."""
    fake_model = MagicMock()
    fake_model.get_text_embedding_batch.side_effect = RuntimeError("connection failed")
    _patch_model(monkeypatch, fake_model)
    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.EmbedRequest(texts=["test"], runtime_endpoint=ENDPOINT)
    with pytest.raises(Exception):  # noqa: B017
        await servicer.Embed(req, ctx)
    assert ctx.aborted_code == grpc.StatusCode.INTERNAL


# ── R4-b: missing runtime_endpoint → INVALID_ARGUMENT ─────────────────────


@pytest.mark.asyncio
async def test_embed_rpc_missing_runtime_endpoint_fails_fast():
    """R4-b: no runtime_endpoint → INVALID_ARGUMENT (no server fallback)."""
    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.EmbedRequest(texts=["a"])
    with pytest.raises(Exception):  # noqa: B017
        await servicer.Embed(req, ctx)
    assert ctx.aborted_code == grpc.StatusCode.INVALID_ARGUMENT
    assert "runtime_endpoint" in ctx.aborted_details


@pytest.mark.asyncio
async def test_embed_rpc_blank_runtime_endpoint_fails_fast():
    """R4-b: whitespace-only endpoint is treated as missing."""
    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.EmbedRequest(texts=["a"], runtime_endpoint="   ")
    with pytest.raises(Exception):  # noqa: B017
        await servicer.Embed(req, ctx)
    assert ctx.aborted_code == grpc.StatusCode.INVALID_ARGUMENT


@pytest.mark.asyncio
async def test_embed_rpc_service_raises_without_endpoint(monkeypatch):
    """R4-b: EmbedRPCService propagates MissingRuntimeEndpoint upward."""
    processed = []

    def _fake_get(model_name="", runtime_endpoint=""):
        from app.core.embeddings import _resolve_base

        processed.append(_resolve_base(runtime_endpoint))
        return MagicMock()

    monkeypatch.setattr(
        "app.services.embed_rpc_service.get_embed_model", _fake_get
    )
    svc = EmbedRPCService()
    from app.core.embeddings import MissingRuntimeEndpoint

    with pytest.raises(MissingRuntimeEndpoint):
        svc.embed(["text"])
    assert processed == []


# ── M2: per-model Embed RPC (EmbedRequest.model) ────────────────────────────


def test_embed_rpc_service_routes_model_param(monkeypatch):
    """EmbedRPCService.embed passes model through to get_embed_model."""
    captured = {}

    def _fake_get(model_name="", runtime_endpoint=""):
        captured["model_name"] = model_name
        captured["runtime_endpoint"] = runtime_endpoint
        return fake_model

    fake_model = MagicMock()
    fake_model.get_text_embedding_batch.return_value = [[0.1, 0.2]]
    monkeypatch.setattr(
        "app.services.embed_rpc_service.get_embed_model", _fake_get
    )
    svc = EmbedRPCService()
    svc.embed(["text"], "bge-m3", ENDPOINT)
    assert captured["model_name"] == "bge-m3"
    assert captured["runtime_endpoint"] == ENDPOINT


@pytest.mark.asyncio
async def test_embed_rpc_model_field_routed(monkeypatch):
    """gRPC Embed RPC: EmbedRequest.model → get_embed_model(model)."""
    fake_model = MagicMock()
    fake_model.get_text_embedding_batch.return_value = [[1.0, 2.0]]
    _patch_model(monkeypatch, fake_model)
    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.EmbedRequest(texts=["a"], model="bge-m3", runtime_endpoint=ENDPOINT)
    resp = await servicer.Embed(req, ctx)
    assert ctx.aborted_code is None
    assert resp.count == 1
    assert resp.dimension == 2


@pytest.mark.asyncio
async def test_embed_rpc_empty_model_uses_default(monkeypatch):
    """gRPC Embed RPC: empty model → empty string passed (server default)."""
    captured = {}

    def _fake_get(model_name="", runtime_endpoint=""):
        captured["model_name"] = model_name
        return fake_model

    fake_model = MagicMock()
    fake_model.get_text_embedding_batch.return_value = [[1.0, 2.0]]
    monkeypatch.setattr(
        "app.services.embed_rpc_service.get_embed_model", _fake_get
    )
    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.EmbedRequest(texts=["a"], model="", runtime_endpoint=ENDPOINT)
    resp = await servicer.Embed(req, ctx)
    assert ctx.aborted_code is None
    assert captured["model_name"] == ""
    assert resp.count == 1


# ── Bug B fix, layer 2: Embed RPC clamps texts to EMBED_SAFE_CHARS ──────────


@pytest.mark.asyncio
async def test_embed_rpc_truncates_oversized_text(monkeypatch):
    """Every text is clamped to EMBED_SAFE_CHARS before embedding."""
    from app.core.config import EMBED_SAFE_CHARS

    fake_model = MagicMock()
    fake_model.get_text_embedding_batch.return_value = [
        [1.0, 2.0],
        [3.0, 4.0],
    ]
    _patch_model(monkeypatch, fake_model)
    servicer = RagEngineServicer()
    ctx = FakeContext()
    long_text = "x" * (EMBED_SAFE_CHARS + 100)
    req = rag_pb.EmbedRequest(texts=[long_text, "short"], runtime_endpoint=ENDPOINT)
    resp = await servicer.Embed(req, ctx)
    assert ctx.aborted_code is None
    assert resp.count == 2
    sent = fake_model.get_text_embedding_batch.call_args[0][0]
    assert len(sent[0]) == EMBED_SAFE_CHARS
    assert sent[1] == "short"


@pytest.mark.asyncio
async def test_embed_rpc_short_text_untouched(monkeypatch):
    """Texts within the cap pass through unmodified."""
    from app.core.config import EMBED_SAFE_CHARS

    fake_model = MagicMock()
    fake_model.get_text_embedding_batch.return_value = [[1.0, 2.0]]
    _patch_model(monkeypatch, fake_model)
    servicer = RagEngineServicer()
    ctx = FakeContext()
    text = "a" * EMBED_SAFE_CHARS  # exactly at the cap — not truncated
    req = rag_pb.EmbedRequest(texts=[text], runtime_endpoint=ENDPOINT)
    await servicer.Embed(req, ctx)
    assert ctx.aborted_code is None
    sent = fake_model.get_text_embedding_batch.call_args[0][0]
    assert sent[0] == text


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-v"]))
