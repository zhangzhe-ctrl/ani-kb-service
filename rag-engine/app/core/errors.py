"""Shared domain errors for rag-engine (R4-b, RAG-SPLIT-P1C issue-004).

``MissingRuntimeEndpoint`` is raised by both the embedding and the LLM paths
and mapped to gRPC ``INVALID_ARGUMENT`` at the server boundary, so it lives
here rather than in either service module.
"""
from __future__ import annotations


class MissingRuntimeEndpoint(ValueError):
    """Raised when a stateless RPC arrives without ``runtime_endpoint``.

    R4-b fail-fast: rag-engine holds no inference endpoint of its own, so a
    request without a KB-resolved endpoint cannot be served. Subclasses
    ``ValueError`` so the gRPC layer's INVALID_ARGUMENT mapping applies.
    """
