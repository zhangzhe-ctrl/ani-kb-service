"""Runtime inference endpoint resolution for the kb consumers.

kb-service calls rag-engine with the *tenant's own* inference endpoint
resolved from an inference service version UUID. After issue-004 the
rag-engine rejects an empty endpoint with ``INVALID_ARGUMENT``, so a
resolver failure must surface as a run failure with a locatable message
instead of silently degrading to an empty endpoint (ADR 0001 §二-R4-b).

Resolution semantics:
  - No client configured (local/unit setups) or an empty service id →
    ``None``: the pre-existing "no resolver" behavior is unchanged.
  - Client configured but resolution raises → ``RuntimeEndpointResolutionError``;
    the caller fails the parse run / rebuild operation with that message.
  - Legacy model-name payloads (v2 messages) are mapped to a service UUID by
    the caller via ``kb_inference_service_mapping``; a missing mapping is a
    hard failure with an explicit reason — never a silent model switch.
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
        self, *, inference_service_id: str, tenant_id: str
    ) -> Any: ...


class RuntimeEndpointResolutionError(RuntimeError):
    """The tenant's inference runtime endpoint could not be resolved."""

    def __init__(
        self,
        *,
        inference_service_id: str,
        tenant_id: str,
        cause: BaseException | None = None,
        reason: str = "",
    ) -> None:
        self.inference_service_id = inference_service_id
        self.tenant_id = tenant_id
        detail = f": {cause}" if cause is not None else ""
        if reason and not detail:
            detail = f": {reason}"
        target = (
            f"service {inference_service_id!r} "
            if inference_service_id
            else "inference runtime endpoint "
        )
        super().__init__(
            f"cannot resolve {target}(tenant {tenant_id}){detail}"
        )


async def resolve_inference_service_id(
    conn: Any,
    *,
    tenant_id: str,
    explicit_id: str,
    kb_row: dict[str, Any] | None,
    role: str,
    env_fallback: str = "",
) -> str:
    """Resolve the inference service version UUID for one model role.

    解析优先级（与 grpc_server 的五入口一致，失败即报错、不猜版本）：

      1. 消息显式携带的 UUID（payload v3）；
      2. KB 行新列（``default_embedding_service_id`` /
         ``default_chat_service_id``）；
      3. KB 行旧列模型名（``embedding_model`` / ``default_inference_service``）
         经 ``kb_inference_service_mapping`` 转换（兼容 v2 消息与旧数据）；
      4. 部署级兜底（``KB_EMBEDDING_SERVICE_ID`` / ``KB_CHAT_SERVICE_ID``，
         仅适用单租户部署）；
      5. 以上皆无 → 失败并给出明确原因（不回落到其他模型）。
    """
    from app.repositories import knowledge_base as kb_repo

    value = (explicit_id or "").strip()
    if value:
        return value

    row = kb_row or {}
    if role == "embedding":
        column_value = str(row.get("default_embedding_service_id") or "")
        legacy_model = str(row.get("embedding_model") or "")
    elif role == "chat":
        column_value = str(row.get("default_chat_service_id") or "")
        legacy_model = str(row.get("default_inference_service") or "")
    else:  # pragma: no cover — defensive, callers pass a known role
        raise ValueError(f"unknown inference role: {role!r}")
    if column_value.strip():
        return column_value.strip()

    if legacy_model.strip() and conn is not None:
        mapped = await kb_repo.get_inference_service_id_by_model(
            conn, tenant_id=tenant_id, served_model_name=legacy_model.strip(),
        )
        if mapped:
            return mapped

    if (env_fallback or "").strip():
        return env_fallback.strip()

    if legacy_model.strip():
        reason = (
            f"no inference service id mapped for legacy {role} model "
            f"{legacy_model!r}; run the backfill tool or pass the service id"
        )
    else:
        reason = (
            f"no {role} inference service id configured on the KB or in the "
            f"request"
        )
    raise RuntimeEndpointResolutionError(
        inference_service_id="", tenant_id=tenant_id, reason=reason,
    )


async def resolve_runtime_endpoint(
    client: EndpointResolver | None,
    *,
    tenant_id: str,
    inference_service_id: str,
    component: str,
) -> Any | None:
    """Resolve the inference service version to its runtime snapshot.

    Returns the client's ``ResolvedEndpoint`` (``base_url`` /
    ``served_model_name`` / ``model_version_id``), or ``None`` when no client
    is configured / the service id is empty (pre-resolver behavior).

    ``component`` only tags the log line (``parse_consumer`` /
    ``rebuild_consumer``).
    """
    service_id = (inference_service_id or "").strip()
    if not service_id or client is None:
        return None
    try:
        return await client.resolve_endpoint(
            inference_service_id=service_id, tenant_id=tenant_id,
        )
    except Exception as exc:  # noqa: BLE001 — surfaced as a run failure
        logger.error(
            "%s: failed to resolve runtime endpoint for inference service %r "
            "(tenant %s): %s", component, service_id, tenant_id, exc,
        )
        raise RuntimeEndpointResolutionError(
            inference_service_id=service_id, tenant_id=tenant_id, cause=exc,
        ) from exc
