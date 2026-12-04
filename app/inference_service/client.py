"""inference-service gRPC client for kb-service.

``InferenceServiceGRPCClient`` wraps the cluster-internal control-plane RPC
``inference.v1.InferenceServiceManager/ResolveInternalEndpoint``: given an
``inference_service_id`` (version UUID chosen by the frontend) it returns the
runtime snapshot of that version — ``base_url`` (already ending in ``/v1``),
the ``served_model_name`` actually served at runtime, and the concrete
``model_version_id``.

The tenant is NOT a request field: it travels in gRPC metadata
``x-ani-tenant-id`` taken from the authenticated context (background jobs use
the task's tenant). kb-service then passes ``base_url`` + ``served_model_name``
through to rag-engine (Embed/Generate) so those stateless RPCs connect
directly to the tenant's own inference service — never through the AI Gateway,
never with a tenant JWT or user API Key.

``base_url`` is a runtime snapshot: callers must NOT cache it. Resolution
happens per call; the dimension of the served model is a model property and
may be cached against ``model_version_id`` (a version bump invalidates it).

Error contract (gRPC code → exception):
    NOT_FOUND        → InferenceServiceNotFoundError  (当前租户没有该版本部署)
    UNAVAILABLE      → InferenceServiceNotReadyError  (未就绪；保留 0.5s 单次重试)
    INVALID_ARGUMENT → InferenceServiceClientError    (版本参数错误)
    others           → InferenceServiceClientError    (保留原始 gRPC 原因)

Transport: mTLS via ``grpc.ssl_channel_credentials(ca, client_cert, client_key)``
with ``grpc.ssl_target_name_override`` set to the configured server TLS name.
Certificate verification is never disabled and the address is never rewritten
(no DNS/namespace guessing, no Pod IPs).

Channel binding follows ``RagEngineGRPCClient``: the channel is created lazily
on first async call so it binds to the event loop of the caller (the gRPC
server's dedicated loop), not the loop active during ``__init__``.
"""
from __future__ import annotations

import asyncio
import logging
import re
import uuid
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

import grpc

from app.generated.inference.v1 import inference_service_pb2 as _pb
from app.generated.inference.v1 import inference_service_pb2_grpc as _pb_grpc

logger = logging.getLogger(__name__)

_NOT_READY_RETRY_DELAY_SECONDS = 0.5

# 租户经 metadata 传递（请求体不含 tenant，避免伪造字段越权）。
_TENANT_METADATA_KEY = "x-ani-tenant-id"

_MTLS_CA_FILE = "ca.crt"
_MTLS_CERT_FILE = "tls.crt"
_MTLS_KEY_FILE = "tls.key"

_UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)


@dataclass(frozen=True)
class ResolvedEndpoint:
    """Result of a successful ResolveInternalEndpoint call."""

    base_url: str  # 已含 /v1，调用方不得重复拼接
    served_model_name: str  # HTTP 请求体的 model
    inference_service_id: str  # 决议的推理服务版本 UUID
    model_version_id: str  # 具体模型版本；维度缓存键


class InferenceServiceNotFoundError(Exception):
    """当前租户没有该 ``inference_service_id`` 的部署（NOT_FOUND）。"""


class InferenceServiceNotReadyError(Exception):
    """部署存在但未就绪 / 运行地址不可用（UNAVAILABLE）。"""


class InferenceServiceClientError(Exception):
    """参数非法或推理服务返回了其他错误（INVALID_ARGUMENT / 其他）。"""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


def validate_inference_service_id(inference_service_id: str) -> str:
    """校验 ``inference_service_id`` 为 UUID（不可信输入）。

    不把模型名 / 推理服务名当版本 UUID，也不凭 id 猜选版本。返回去除首尾
    空白后的 UUID 字符串；不合法抛 :class:`InferenceServiceClientError`。
    """
    value = (inference_service_id or "").strip()
    if not value:
        raise InferenceServiceClientError("inference_service_id is required")
    if not _UUID_RE.match(value):
        raise InferenceServiceClientError(
            f"inference_service_id {inference_service_id!r} is not a valid UUID"
        )
    return str(uuid.UUID(value))


def validate_base_url(base_url: str) -> str:
    """校验 resolver 返回的 ``base_url``（非法 URL 直接报错，不透传给 rag-engine）。

    要求 http/https scheme + host，且已含 ``/v1`` 前缀；不合法抛
    :class:`InferenceServiceClientError`。
    """
    value = (base_url or "").strip()
    parts = urlsplit(value)
    if parts.scheme not in ("http", "https") or not parts.netloc:
        raise InferenceServiceClientError(
            f"inference service returned invalid base_url {base_url!r}"
        )
    if not parts.path.rstrip("/").endswith("/v1"):
        raise InferenceServiceClientError(
            f"inference service base_url {base_url!r} must include '/v1'"
        )
    return value.rstrip("/")


class InferenceServiceGRPCClient:
    """gRPC client for ``inference.v1.InferenceServiceManager``."""

    def __init__(
        self,
        addr: str = "ani-inference-grpc.ani-system.svc.cluster.local:19090",
        *,
        tls_name: str = "",
        cert_dir: str = "",
        channel: grpc.aio.Channel | None = None,
        timeout: float = 10.0,
        not_ready_retries: int = 1,
    ) -> None:
        self._addr = addr
        self._tls_name = tls_name
        self._cert_dir = cert_dir
        self._channel = channel  # may be None — created lazily in _ensure_channel
        self._stub = None
        self._timeout = timeout
        self._not_ready_retries = not_ready_retries

    def _build_channel(self) -> grpc.aio.Channel:
        """Create the gRPC channel: mTLS when certs are configured.

        ``cert_dir`` 下有 ``ca.crt`` / ``tls.crt`` / ``tls.key`` 时走 mTLS
        （composite credentials：TLS 传输 + 服务端 TLS 名称覆盖）；缺任一文件
        视为配置错误直接抛出，不静默降级为明文或关闭校验。
        """
        if not self._cert_dir:
            if self._tls_name:
                raise InferenceServiceClientError(
                    "inference TLS name configured without mTLS cert dir"
                )
            # dev/本机无证书：明文（部署必须挂载证书）。
            return grpc.aio.insecure_channel(self._addr)

        base = Path(self._cert_dir)
        ca_path = base / _MTLS_CA_FILE
        cert_path = base / _MTLS_CERT_FILE
        key_path = base / _MTLS_KEY_FILE
        missing = [str(p) for p in (ca_path, cert_path, key_path) if not p.is_file()]
        if missing:
            raise InferenceServiceClientError(
                f"inference mTLS cert dir {self._cert_dir!r} missing: {missing}"
            )
        if not self._tls_name:
            raise InferenceServiceClientError(
                "inference mTLS requires a server TLS name (ssl_target_name_override)"
            )
        creds = grpc.ssl_channel_credentials(
            root_certificates=ca_path.read_bytes(),
            private_key=key_path.read_bytes(),
            certificate_chain=cert_path.read_bytes(),
        )
        options = (("grpc.ssl_target_name_override", self._tls_name),)
        return grpc.aio.secure_channel(self._addr, creds, options=options)

    def _ensure_channel(self) -> None:
        """Lazily create the gRPC channel + stub on first use.

        Binds the channel to the caller's event loop, not the loop active
        during ``__init__`` (gRPC server dedicated-loop architecture).
        """
        if self._channel is None:
            self._channel = self._build_channel()
        if self._stub is None:
            self._stub = _pb_grpc.InferenceServiceManagerStub(self._channel)

    async def aclose(self) -> None:
        if self._channel is not None:
            await self._channel.close()

    async def __aenter__(self) -> "InferenceServiceGRPCClient":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.aclose()

    async def resolve_endpoint(
        self, *, inference_service_id: str, tenant_id: str
    ) -> ResolvedEndpoint:
        """Resolve one inference service version to its runtime snapshot.

        Args:
            inference_service_id: Version UUID chosen by the frontend (never a
                model name). Validated locally before the RPC.
            tenant_id: KB owner tenant, sent via metadata ``x-ani-tenant-id``.

        Returns:
            A :class:`ResolvedEndpoint` whose ``base_url`` backs the OpenAI
            client (``{base_url}/chat/completions`` or ``{base_url}/embeddings``)
            and whose ``served_model_name`` MUST be the request ``model``.

        Raises:
            InferenceServiceClientError: invalid UUID / bad ``base_url`` in the
                response / transport or unexpected gRPC failure.
            InferenceServiceNotFoundError: the tenant has no deployment of this
                version (NOT_FOUND).
            InferenceServiceNotReadyError: not ready (UNAVAILABLE) — retried
                once after 0.5s, then raised.
        """
        service_id = validate_inference_service_id(inference_service_id)
        if not (tenant_id or "").strip():
            raise InferenceServiceClientError("tenant_id is required")

        request = _pb.ResolveInternalEndpointRequest(
            inference_service_id=service_id
        )
        metadata = ((_TENANT_METADATA_KEY, tenant_id),)
        self._ensure_channel()
        attempts = max(1, self._not_ready_retries + 1)
        resp = None
        for attempt in range(1, attempts + 1):
            try:
                resp = await self._stub.ResolveInternalEndpoint(
                    request, timeout=self._timeout, metadata=metadata
                )
                break
            except grpc.aio.AioRpcError as exc:
                code = exc.code()
                if code == grpc.StatusCode.NOT_FOUND:
                    raise InferenceServiceNotFoundError(
                        f"no deployment of inference service {service_id!r} "
                        f"(tenant {tenant_id}): {exc.details()}"
                    ) from exc
                if code == grpc.StatusCode.UNAVAILABLE:
                    if attempt < attempts:
                        # 发布窗口抖动：等待后重试一次。
                        await asyncio.sleep(_NOT_READY_RETRY_DELAY_SECONDS)
                        continue
                    raise InferenceServiceNotReadyError(
                        f"inference service {service_id!r} (tenant {tenant_id}) "
                        f"is not ready: {exc.details()}"
                    ) from exc
                if code == grpc.StatusCode.INVALID_ARGUMENT:
                    raise InferenceServiceClientError(
                        f"ResolveInternalEndpoint rejected inference_service_id="
                        f"{service_id!r} (tenant {tenant_id}): {exc.details()}",
                        status_code=code.value[0],
                    ) from exc
                raise InferenceServiceClientError(
                    f"ResolveInternalEndpoint failed for {service_id!r}: "
                    f"{exc.details()}",
                    status_code=(code.value[0] if code is not None else None),
                ) from exc

        assert resp is not None  # loop 只在成功赋值后 break
        base_url = validate_base_url(resp.base_url)
        return ResolvedEndpoint(
            base_url=base_url,
            served_model_name=resp.served_model_name,
            inference_service_id=resp.inference_service_id or service_id,
            model_version_id=resp.model_version_id,
        )
