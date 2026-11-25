"""Runtime inference endpoint resolution for the kb consumers.

kb-service calls rag-engine with the *tenant's own* inference endpoint
(per-tenant resolver). After issue-004 the rag-engine rejects an empty
endpoint with ``INVALID_ARGUMENT``, so a resolver failure must surface as
a run failure with a locatable message instead of silently degrading to
an empty endpoint (ADR 0001 §二-R4-b).

Resolution semantics:
  - No client configured (local/unit setups) or an empty model name →
    ``("", "")``: the pre-existing "no resolver" behavior is unchanged.
  - Client configured but resolution raises → ``RuntimeEndpointResolutionError``;
    the caller fails the parse run / rebuild operation with that message.
"""
from __future__ import annotations

import logging
from typing import Any, Protocol, runtime_checkable

logger = logging.getLogger(__name__)


@runtime_checkable
class EndpointResolver(Protocol):
    """Subset of ``InferenceServiceGRPCClient`` used here.

    Fakes in tests only need to provide this one coroutine, so the module
    depends on the shape rather than on ``Any``.
    """

    async def resolve_endpoint(
        self, *, tenant_id: str, served_model_name: str
    ) -> Any: ...


class RuntimeEndpointResolutionError(RuntimeError):
    """The tenant's inference runtime endpoint could not be resolved."""

    def __init__(
        self,
        *,
        model: str,
        tenant_id: str,
        cause: BaseException | None = None,
    ) -> None:
        self.model = model
        self.tenant_id = tenant_id
        detail = f": {cause}" if cause is not None else ""
        super().__init__(
            f"cannot resolve inference runtime endpoint for model "
            f"{model!r} (tenant {tenant_id}){detail}"
        )


async def resolve_runtime_endpoint(
    client: EndpointResolver | None,
    *,
    tenant_id: str,
    model: str,
    component: str,
) -> tuple[str, str]:
    """Resolve ``(base_url, canonical served_model_name)`` for ``model``.

    ``component`` only tags the log line (``parse_consumer`` /
    ``rebuild_consumer``).
    """
    model = (model or "").strip()
    if not model or client is None:
        return "", ""
    try:
        resolved = await client.resolve_endpoint(
            tenant_id=tenant_id, served_model_name=model,
        )
    except Exception as exc:  # noqa: BLE001 — surfaced as a run failure
        logger.error(
            "%s: failed to resolve runtime endpoint for model %r "
            "(tenant %s): %s", component, model, tenant_id, exc,
        )
        raise RuntimeEndpointResolutionError(
            model=model, tenant_id=tenant_id, cause=exc,
        ) from exc
    return resolved.base_url, resolved.served_model_name or model
