"""Tests for embeddings.py LlamaIndex wrapper removal (RAG-REFACTOR-STEP-2 / Plan §2.3).

Validates that ``get_embed_model()`` returns the plain
``OpenAICompatibleEmbedding`` adapter directly (no LlamaIndex
``BaseEmbedding`` wrapper), so the new Embed RPC path does not depend on
LlamaIndex.

R4-b (issue-004): the adapter endpoint comes from the per-request
``runtime_endpoint`` only — there is no server-side fallback base, so an
empty endpoint raises ``MissingRuntimeEndpoint``.

Stubs (including llama_index.core.embeddings.BaseEmbedding) are in conftest.py.
"""
from __future__ import annotations

import asyncio
from unittest.mock import MagicMock

import pytest
from app.core import embeddings
from app.core.embeddings import MissingRuntimeEndpoint, OpenAICompatibleEmbedding

ENDPOINT = "http://inference-service.test:9104/v1"


# ── get_embed_model returns OpenAICompatibleEmbedding (no wrapper) ─────────


def test_get_embed_model_returns_openai_compatible_embedding():
    """STEP-2: get_embed_model() returns OpenAICompatibleEmbedding directly
    (no LlamaIndex BaseEmbedding wrapper)."""
    asyncio.run(embeddings.init_embedding_model("BAAI/bge-m3"))
    model = embeddings.get_embed_model(runtime_endpoint=ENDPOINT)
    assert isinstance(model, OpenAICompatibleEmbedding)
    assert model.model_name == "BAAI/bge-m3"


def test_get_embed_model_no_wrapped_model_attribute():
    """STEP-2: the _wrapped_model global has been removed."""
    # _wrapped_model should not exist as a module attribute.
    assert not hasattr(embeddings, "_wrapped_model")
    # The legacy ``_model`` module alias has been removed too (M2 registry
    # replaced the single-model global).
    assert not hasattr(embeddings, "_model")


def test_get_embed_model_raises_before_init():
    """get_embed_model() raises RuntimeError when not initialised."""
    embeddings._models.clear()
    embeddings._default_name = ""
    with pytest.raises(RuntimeError, match="not initialised"):
        embeddings.get_embed_model(runtime_endpoint=ENDPOINT)


# ── R4-b: runtime_endpoint is mandatory (no server fallback) ───────────────


def test_get_embed_model_requires_runtime_endpoint():
    """R4-b fail-fast: empty runtime_endpoint raises MissingRuntimeEndpoint."""
    asyncio.run(embeddings.init_embedding_model("test-model"))
    with pytest.raises(MissingRuntimeEndpoint):
        embeddings.get_embed_model("test-model")


def test_resolve_base_rejects_empty_endpoint():
    """_resolve_base has no fallback: empty/blank → MissingRuntimeEndpoint."""
    for value in ("", "   "):
        with pytest.raises(MissingRuntimeEndpoint):
            embeddings._resolve_base(value)


def test_resolve_base_adds_http_scheme():
    """A bare host:port endpoint gets an explicit scheme."""
    assert embeddings._resolve_base("inference:9104/v1") == "http://inference:9104/v1"
    assert embeddings._resolve_base(ENDPOINT) == ENDPOINT


def test_embedding_api_base_default_is_empty():
    """ADR 盘点 #5 / R4-b: the decommissioned 10.10.20.197 default is cleared.

    The key survives only as a deprecated no-op; it must never carry an
    endpoint default again.
    """
    from app.core.config import settings

    assert settings.embedding_api_base == ""
    assert settings.vllm_api_base == ""
    assert "10.10.20.197" not in settings.embedding_api_base


# ── M2: per-model registry ─────────────────────────────────────────────────


def test_get_embed_model_per_model_name_caches_adapters():
    """get_embed_model(name) returns one cached adapter per model name."""
    embeddings._models.clear()
    asyncio.run(embeddings.init_embedding_model("default-model"))
    a1 = embeddings.get_embed_model("model-a", ENDPOINT)
    a2 = embeddings.get_embed_model("model-a", ENDPOINT)
    b = embeddings.get_embed_model("model-b", ENDPOINT)
    assert a1 is a2  # cached
    assert a1 is not b  # distinct models → distinct adapters
    assert a1.model_name == "model-a"
    assert b.model_name == "model-b"
    # Default entry preserved after registering other models.
    assert embeddings.get_embed_model("", ENDPOINT).model_name == "default-model"


def test_get_embed_model_empty_name_falls_back_to_default():
    """Empty model_name resolves to the default registered at init."""
    embeddings._models.clear()
    asyncio.run(embeddings.init_embedding_model("qwen-emb"))
    m = embeddings.get_embed_model("", ENDPOINT)
    assert m.model_name == "qwen-emb"
    assert m is embeddings.get_embed_model(runtime_endpoint=ENDPOINT)


def test_get_embed_model_cached_per_endpoint():
    """R4-b: adapters are keyed by endpoint too — different KBs differ."""
    embeddings._models.clear()
    asyncio.run(embeddings.init_embedding_model("m"))
    a = embeddings.get_embed_model("m", ENDPOINT)
    b = embeddings.get_embed_model("m", "http://other:9104/v1")
    assert a is not b


# ── P1: bounded adapter cache (LRU) + explicit release ────────────────────


def _fake_clients(monkeypatch) -> dict[str, MagicMock]:
    """Replace the OpenAI client factory and record one client per base URL."""
    built: dict[str, MagicMock] = {}

    def _make(api_base: str, api_key: str, timeout: float) -> MagicMock:
        client = MagicMock()
        built[api_base] = client
        return client

    monkeypatch.setattr(embeddings, "_make_openai_client", _make)
    return built


def test_cache_eviction_closes_evicted_adapter(monkeypatch):
    """The cache is bounded: inserting past the cap closes the oldest adapter."""
    embeddings._models.clear()
    asyncio.run(embeddings.init_embedding_model("m"))
    built = _fake_clients(monkeypatch)

    limit = embeddings.MAX_CACHED_ADAPTERS
    endpoints = [f"http://host{i}.test:9104/v1" for i in range(limit + 1)]
    for endpoint in endpoints:
        embeddings.get_embed_model("m", endpoint)

    assert len(embeddings._models) == limit
    assert endpoints[0] not in {base for base, _ in embeddings._models}
    built[endpoints[0]].close.assert_called_once()
    assert endpoints[-1] in {base for base, _ in embeddings._models}


def test_cache_hit_refreshes_lru_position(monkeypatch):
    """A cache hit promotes the adapter, so it is not the next eviction."""
    embeddings._models.clear()
    asyncio.run(embeddings.init_embedding_model("m"))
    _fake_clients(monkeypatch)

    limit = embeddings.MAX_CACHED_ADAPTERS
    oldest = "http://oldest.test:9104/v1"
    second = "http://second.test:9104/v1"
    embeddings.get_embed_model("m", oldest)
    embeddings.get_embed_model("m", second)
    for i in range(limit - 2):
        embeddings.get_embed_model("m", f"http://fill{i}.test:9104/v1")

    embeddings.get_embed_model("m", oldest)  # hit → most recently used
    embeddings.get_embed_model("m", "http://extra.test:9104/v1")  # forces eviction

    bases = {base for base, _ in embeddings._models}
    assert oldest in bases  # refreshed, survived
    assert second not in bases  # now the LRU entry


def test_close_embed_models_releases_all_and_is_idempotent(monkeypatch):
    """close_embed_models() empties the cache, closing every adapter once."""
    embeddings._models.clear()
    asyncio.run(embeddings.init_embedding_model("m"))
    built = _fake_clients(monkeypatch)

    embeddings.get_embed_model("m", ENDPOINT)
    embeddings.get_embed_model("m", "http://other.test:9104/v1")

    embeddings.close_embed_models()
    assert len(embeddings._models) == 0
    for client in built.values():
        assert client.close.call_count == 1

    embeddings.close_embed_models()  # idempotent: nothing left to close
    for client in built.values():
        assert client.close.call_count == 1


def test_reinit_closes_previously_cached_adapters(monkeypatch):
    """init_embedding_model() closes the old cache before switching default."""
    embeddings._models.clear()
    asyncio.run(embeddings.init_embedding_model("m-old"))
    built = _fake_clients(monkeypatch)
    embeddings.get_embed_model("m-old", ENDPOINT)

    asyncio.run(embeddings.init_embedding_model("m-new"))

    assert len(embeddings._models) == 0
    built[ENDPOINT].close.assert_called_once()
    assert embeddings.get_embed_model("", ENDPOINT).model_name == "m-new"


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-v"]))
