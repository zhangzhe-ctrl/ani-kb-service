"""Embedding model registry (US-013 / SPEC §5.1, §1.3, model switching M2).

The embedding model is served by the KB owner's inference service via an
OpenAI compatible ``/v1/embeddings`` endpoint. rag-engine calls the remote
service through a lightweight adapter backed by the ``openai`` Python SDK,
so write-side and query-side embeddings share the same model endpoint
(SPEC §1.3 "嵌入统一").

Adapters are cached per ``(runtime_endpoint, model name)``: the Embed RPC
carries the KB's ``embedding_model`` in ``EmbedRequest.model`` and the
resolved inference service cluster endpoint in
``EmbedRequest.runtime_endpoint``. The model is already tenant-scoped (a
tenant's KB resolves its own inference service), so the RPC addresses that
service directly rather than routing through the AI Gateway.

R4-b (fail-fast): there is **no** server-side fallback endpoint. An empty
``runtime_endpoint`` is a contract violation and raises
:class:`MissingRuntimeEndpoint`; the gRPC layer maps it to
``INVALID_ARGUMENT``. The interim machine ``10.10.20.197:8006`` is gone.

We implement a custom :class:`OpenAICompatibleEmbedding` rather than using
``llama_index.embeddings.openai.OpenAIEmbedding`` because the latter
validates ``model`` against a fixed OpenAI model enum and rejects custom
model names (e.g. ``BAAI/bge-m3``). The inference service exposes
arbitrary model names, so we need a pass-through adapter. Note the remote
endpoint requires the FULL prefixed model name ("BAAI/bge-m3"); bare
aliases ("bge-m3") are NOT recognised.
"""
from __future__ import annotations

import threading
from collections import OrderedDict
from typing import Any

from app.core.config import settings
from app.core.endpoints import resolve_runtime_base
from app.core.errors import MissingRuntimeEndpoint

# ``MissingRuntimeEndpoint`` now lives in ``app.core.errors`` (shared with the
# LLM path); re-exported here because this module's public surface raises it.
__all__ = [
    "MissingRuntimeEndpoint",
    "OpenAICompatibleEmbedding",
    "get_embed_model",
    "init_embedding_model",
    "close_embed_models",
]

# Upper bound on cached adapters. With R4-b the endpoint is per-KB, so the key
# space grows with the number of tenants; an unbounded dict would leak one
# OpenAI client (and its httpx pool) per KB forever. Evicted adapters are
# closed. 64 comfortably covers a deployment's active KBs while bounding
# memory/file descriptors.
MAX_CACHED_ADAPTERS = 64

# Per-(endpoint, model) adapter cache: (runtime_endpoint, model name) ->
# OpenAICompatibleEmbedding, in LRU order (oldest first). Entries are created
# lazily by ``get_embed_model``; nothing is pre-registered (there is no
# fallback endpoint to pre-warm against).
_models: OrderedDict[tuple[str, str], OpenAICompatibleEmbedding] = OrderedDict()
_default_name = ""
_lock = threading.Lock()


def _make_openai_client(api_base: str, api_key: str, timeout: float) -> Any:
    """Build an ``openai.OpenAI`` client (factory, kept module-level so it
    can be monkeypatched in tests without touching the pydantic model)."""
    from openai import OpenAI

    return OpenAI(
        base_url=api_base,
        # ``api_key`` must be non-empty for the SDK; "EMPTY" is the convention
        # for no-auth OpenAI-compatible servers (e.g. vLLM/sglang).
        api_key=api_key or "EMPTY",
        timeout=timeout,
    )


class OpenAICompatibleEmbedding:
    """Remote embedding adapter for an OpenAI-compatible ``/v1/embeddings``
    endpoint that serves arbitrary (non-OpenAI) model names.

    This adapter is framework-light (not a pydantic ``BaseEmbedding`` subclass)
    so it avoids the enum validation that ``OpenAIEmbedding`` performs on the
    model name. It exposes ``get_text_embedding`` /
    ``get_text_embedding_batch`` / ``get_query_embedding``.
    """

    def __init__(
        self,
        *,
        model: str,
        api_base: str,
        api_key: str = "",
        embed_batch_size: int = 100,
        timeout: float = 60.0,
    ) -> None:
        self._model = model
        self._batch_size = embed_batch_size
        self._client = _make_openai_client(api_base, api_key, timeout)

    def get_text_embedding(self, text: str) -> list[float]:
        return self.get_text_embedding_batch([text])[0]

    def get_query_embedding(self, text: str) -> list[float]:
        # Write and query share the same embedding endpoint (SPEC §1.3).
        return self.get_text_embedding(text)

    def get_text_embedding_batch(self, texts: list[str]) -> list[list[float]]:
        out: list[list[float]] = []
        for i in range(0, len(texts), self._batch_size):
            chunk = texts[i : i + self._batch_size]
            resp = self._client.embeddings.create(model=self._model, input=chunk)
            ordered = sorted(resp.data, key=lambda d: d.index)
            out.extend([list(map(float, e)) for e in (d.embedding for d in ordered)])
        return out

    @property
    def model_name(self) -> str:
        return self._model

    def close(self) -> None:
        """Close the underlying OpenAI client (releases its httpx pool)."""
        client = self._client
        close = getattr(client, "close", None)
        if callable(close):
            close()


def _resolve_base(runtime_endpoint: str) -> str:
    """Return the embedding API base for ``runtime_endpoint``.

    Delegates to :func:`app.core.endpoints.resolve_runtime_base` so the
    embedding and LLM paths cannot drift (R4-b).
    """
    return resolve_runtime_base(runtime_endpoint, service="embedding")


def _build_adapter(model_name: str, api_base: str) -> OpenAICompatibleEmbedding:
    """Construct one adapter for ``model_name`` against ``api_base``."""
    return OpenAICompatibleEmbedding(
        model=model_name,
        api_base=api_base,
        api_key=settings.embedding_api_key,
        embed_batch_size=100,
    )


def get_embed_model(
    model_name: str = "", runtime_endpoint: str = ""
) -> OpenAICompatibleEmbedding:
    """Return the embedding adapter for ``(runtime_endpoint, model_name)``.

    Args:
        model_name: Per-KB embedding model name (from the KB row's
            ``embedding_model`` column). Empty falls back to the default
            name registered by ``init_embedding_model``.
        runtime_endpoint: Cluster endpoint of the KB owner's inference
            service (``EmbedRequest.runtime_endpoint``), already
            tenant-scoped. **Required** — empty raises
            :class:`MissingRuntimeEndpoint` (R4-b fail-fast).

    Adapters are cached per ``(runtime_endpoint, model_name)``, so switching
    models or services per request costs nothing after the first call.
    """
    base = _resolve_base(runtime_endpoint)
    evicted: list[OpenAICompatibleEmbedding] = []
    with _lock:
        if not _default_name:
            raise RuntimeError(
                "embedding model not initialised; call init_embedding_model() first"
            )
        name = model_name or _default_name or settings.embedding_model
        key = (base, name)
        model = _models.get(key)
        if model is None:
            model = _build_adapter(name, base)
            _models[key] = model
            while len(_models) > MAX_CACHED_ADAPTERS:
                _, stale = _models.popitem(last=False)
                evicted.append(stale)
        else:
            _models.move_to_end(key)  # refresh LRU position
    # Close outside the lock: closing an httpx pool can block briefly and
    # must not serialise unrelated embedding requests.
    for stale in evicted:
        stale.close()
    return model


def close_embed_models() -> None:
    """Close every cached embedding adapter (process shutdown / reload).

    Releases the httpx connection pool held by each adapter's OpenAI client.
    Called by ``RagEngineServicer.close()``; safe to call repeatedly.
    """
    with _lock:
        adapters = list(_models.values())
        _models.clear()
    for adapter in adapters:
        adapter.close()


async def init_embedding_model(model_name: str | None = None) -> None:
    """Record the default embedding model name (called once at startup).

    R4-b: no adapter is pre-warmed because there is no server-side endpoint
    to warm against — every request supplies its own ``runtime_endpoint``.
    The default name is only used when ``EmbedRequest.model`` is empty.
    """
    global _default_name
    name = model_name or settings.embedding_model
    with _lock:
        # Close (not merely drop) any previously cached adapters so a reload
        # does not leak their connection pools. Swapping the default name and
        # draining the cache happen together so a concurrent request never
        # sees "no default" mid-reload.
        adapters = list(_models.values())
        _models.clear()
        _default_name = name
    for adapter in adapters:
        adapter.close()
