"""Runtime inference endpoint resolution (R4-b, RAG-SPLIT-P1C issue-004).

Both the embedding and the LLM paths resolve ``runtime_endpoint`` the same
way: it is mandatory (there is no server-side fallback since the interim
machine was decommissioned) and a bare ``host:port`` gets an explicit
scheme. Keeping one implementation stops the two paths from drifting.
"""
from __future__ import annotations

from app.core.errors import MissingRuntimeEndpoint


def resolve_runtime_base(runtime_endpoint: str, *, service: str) -> str:
    """Return the API base for a request-supplied ``runtime_endpoint``.

    Args:
        runtime_endpoint: Cluster endpoint of the KB owner's inference
            service, already tenant-scoped.
        service: Label used in the error message (``"embedding"`` / ``"LLM"``)
            so operators can tell which path rejected the request.

    Raises:
        MissingRuntimeEndpoint: ``runtime_endpoint`` is empty or whitespace.

    The OpenAI SDK requires an explicit scheme, so a bare ``host:port`` is
    prefixed with ``http://``.
    """
    endpoint = (runtime_endpoint or "").strip()
    if not endpoint:
        raise MissingRuntimeEndpoint(
            f"runtime_endpoint is required: rag-engine has no fallback "
            f"{service} endpoint (R4-b)"
        )
    if not endpoint.startswith(("http://", "https://")):
        endpoint = "http://" + endpoint
    return endpoint
