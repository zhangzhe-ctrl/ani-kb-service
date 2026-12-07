"""Inbound mTLS identity and method authorization for the KB lifecycle RPCs.

Only the five trusted tenant-lifecycle methods are exposed to the Governance
service identity. The ordinary ``kb.v1.KBService`` keeps its existing business
semantics and is not wrapped by this interceptor.
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Any

import grpc

from app.repositories.tenant_lifecycle import TRUSTED_TENANT_ACTOR

LIFECYCLE_SERVICE_PREFIX = "/kb.v1.TenantKBLifecycleService/"
CHECK_TENANT_KB_DISPOSITION = LIFECYCLE_SERVICE_PREFIX + "CheckTenantKBDisposition"
FENCE_TENANT_KB = LIFECYCLE_SERVICE_PREFIX + "FenceTenantKB"
DRAIN_TENANT_KB = LIFECYCLE_SERVICE_PREFIX + "DrainTenantKB"
DISPOSE_TENANT_KB = LIFECYCLE_SERVICE_PREFIX + "DisposeTenantKB"
GET_COMPONENT_COMMAND = LIFECYCLE_SERVICE_PREFIX + "GetComponentCommand"

KB_LIFECYCLE_METHODS = frozenset(
    {
        CHECK_TENANT_KB_DISPOSITION,
        FENCE_TENANT_KB,
        DRAIN_TENANT_KB,
        DISPOSE_TENANT_KB,
        GET_COMPONENT_COMMAND,
    }
)
KB_LIFECYCLE_PRINCIPAL = "ani-governance"

_COMMAND_METHODS = frozenset(
    {FENCE_TENANT_KB, DRAIN_TENANT_KB, DISPOSE_TENANT_KB}
)


class KBLifecycleAuthError(Exception):
    """Authentication/authorization failure mapped to a stable gRPC status."""

    def __init__(self, code: grpc.StatusCode, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class KBLifecyclePrincipal:
    identity: str
    method: str
    tenant_id: str


def _metadata_values(context: Any, name: str) -> list[str]:
    values: list[str] = []
    try:
        metadata = context.invocation_metadata()
    except Exception:  # noqa: BLE001 — missing metadata is a denial
        return values
    for key, value in metadata:
        if isinstance(key, bytes):
            try:
                key = key.decode("ascii")
            except UnicodeDecodeError:
                continue
        if str(key).lower() != name:
            continue
        if isinstance(value, bytes):
            try:
                values.append(value.decode("ascii"))
            except UnicodeDecodeError:
                values.append("")
        else:
            values.append(str(value))
    return values


def read_single_metadata(context: Any, name: str) -> str:
    """Return exactly one non-empty metadata value; reject duplicates/empty."""
    values = _metadata_values(context, name)
    if len(values) != 1 or not values[0]:
        raise KBLifecycleAuthError(
            grpc.StatusCode.UNAUTHENTICATED, "KB_LIFECYCLE_IDENTITY_REQUIRED"
        )
    return values[0]


def _canonical_uuid(value: str) -> str | None:
    try:
        parsed = uuid.UUID(value)
    except (ValueError, AttributeError, TypeError):
        return None
    if parsed.int == 0 or str(parsed) != value:
        return None
    return str(parsed)


def extract_verified_peer_identity(context: Any) -> str:
    """Read the peer identity verified by the TLS layer, never from metadata."""
    try:
        auth = context.auth_context()
    except Exception as exc:  # noqa: BLE001
        raise KBLifecycleAuthError(
            grpc.StatusCode.UNAUTHENTICATED, "KB_LIFECYCLE_IDENTITY_REQUIRED"
        ) from exc
    security = auth.get("transport_security_type", [])
    if len(security) != 1 or security[0] not in (b"ssl", b"tls", "ssl", "tls"):
        raise KBLifecycleAuthError(
            grpc.StatusCode.UNAUTHENTICATED, "KB_LIFECYCLE_IDENTITY_REQUIRED"
        )
    try:
        identity_key = context.peer_identity_key()
    except Exception as exc:  # noqa: BLE001
        raise KBLifecycleAuthError(
            grpc.StatusCode.UNAUTHENTICATED, "KB_LIFECYCLE_IDENTITY_REQUIRED"
        ) from exc
    if identity_key != "x509_subject_alternative_name":
        raise KBLifecycleAuthError(
            grpc.StatusCode.UNAUTHENTICATED, "KB_LIFECYCLE_IDENTITY_REQUIRED"
        )
    identities = context.peer_identities() or ()
    if len(identities) != 1:
        raise KBLifecycleAuthError(
            grpc.StatusCode.UNAUTHENTICATED, "KB_LIFECYCLE_IDENTITY_REQUIRED"
        )
    identity = identities[0]
    if isinstance(identity, bytes):
        try:
            identity = identity.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise KBLifecycleAuthError(
                grpc.StatusCode.UNAUTHENTICATED,
                "KB_LIFECYCLE_IDENTITY_REQUIRED",
            ) from exc
    if not identity:
        raise KBLifecycleAuthError(
            grpc.StatusCode.UNAUTHENTICATED, "KB_LIFECYCLE_IDENTITY_REQUIRED"
        )
    return identity


def _request_tenant_id(method: str, request: Any) -> str:
    if method in _COMMAND_METHODS:
        if not request.HasField("command"):
            return ""
        return str(request.command.resource_tenant_id or "")
    return str(request.resource_tenant_id or "")


def require_kb_lifecycle_principal(
    context: Any, method: str, request_tenant_id: str
) -> KBLifecyclePrincipal:
    """Validate the trusted service, method, actor and tenant binding."""
    if method not in KB_LIFECYCLE_METHODS:
        raise KBLifecycleAuthError(
            grpc.StatusCode.PERMISSION_DENIED, "KB_LIFECYCLE_METHOD_NOT_AUTHORIZED"
        )
    identity = extract_verified_peer_identity(context)
    if identity != KB_LIFECYCLE_PRINCIPAL:
        raise KBLifecycleAuthError(
            grpc.StatusCode.PERMISSION_DENIED, "KB_LIFECYCLE_CALLER_DENIED"
        )
    actor = read_single_metadata(context, "x-ani-actor")
    if actor != TRUSTED_TENANT_ACTOR:
        raise KBLifecycleAuthError(
            grpc.StatusCode.PERMISSION_DENIED, "KB_LIFECYCLE_CALLER_DENIED"
        )
    tenant = _canonical_uuid(read_single_metadata(context, "x-ani-tenant-id"))
    if tenant is None:
        raise KBLifecycleAuthError(
            grpc.StatusCode.UNAUTHENTICATED, "KB_LIFECYCLE_IDENTITY_REQUIRED"
        )
    request_tenant = _canonical_uuid(str(request_tenant_id or ""))
    if request_tenant is None:
        raise KBLifecycleAuthError(
            grpc.StatusCode.INVALID_ARGUMENT, "KB_LIFECYCLE_REQUEST_TENANT_INVALID"
        )
    if request_tenant != tenant:
        raise KBLifecycleAuthError(
            grpc.StatusCode.PERMISSION_DENIED, "KB_LIFECYCLE_TENANT_MISMATCH"
        )
    return KBLifecyclePrincipal(identity=identity, method=method, tenant_id=tenant)


def _deny_handler(handler: Any, reason: str) -> Any:
    def deny(request: Any, context: Any) -> None:
        context.abort(grpc.StatusCode.PERMISSION_DENIED, reason)

    return _wrap_handler(handler, deny)


def _wrap_handler(handler: Any, behavior: Any) -> Any:
    if handler.unary_unary is not None:
        return grpc.unary_unary_rpc_method_handler(
            behavior,
            request_deserializer=handler.request_deserializer,
            response_serializer=handler.response_serializer,
        )
    if handler.unary_stream is not None:
        return grpc.unary_stream_rpc_method_handler(
            behavior,
            request_deserializer=handler.request_deserializer,
            response_serializer=handler.response_serializer,
        )
    if handler.stream_unary is not None:
        return grpc.stream_unary_rpc_method_handler(
            behavior,
            request_deserializer=handler.request_deserializer,
            response_serializer=handler.response_serializer,
        )
    return grpc.stream_stream_rpc_method_handler(
        behavior,
        request_deserializer=handler.request_deserializer,
        response_serializer=handler.response_serializer,
    )


def _method_name(handler_call_details: Any) -> str:
    method = handler_call_details.method
    if isinstance(method, bytes):
        return method.decode("utf-8", "strict")
    return str(method)


class KBLifecycleAuthInterceptor(grpc.ServerInterceptor):
    """Authenticate before the handler runs; deny unlisted lifecycle methods."""

    def intercept_service(self, continuation: Any, handler_call_details: Any) -> Any:
        method = _method_name(handler_call_details)
        if not method.startswith(LIFECYCLE_SERVICE_PREFIX):
            return continuation(handler_call_details)
        handler = continuation(handler_call_details)
        if handler is None:
            return None
        if method not in KB_LIFECYCLE_METHODS:
            return _deny_handler(handler, "KB_LIFECYCLE_METHOD_NOT_AUTHORIZED")
        if handler.unary_unary is None:
            return _deny_handler(handler, "KB_LIFECYCLE_METHOD_NOT_AUTHORIZED")
        original = handler.unary_unary

        def authenticate(request: Any, context: Any) -> Any:
            try:
                require_kb_lifecycle_principal(
                    context, method, _request_tenant_id(method, request)
                )
            except KBLifecycleAuthError as exc:
                context.abort(exc.code, exc.message)
            return original(request, context)

        return grpc.unary_unary_rpc_method_handler(
            authenticate,
            request_deserializer=handler.request_deserializer,
            response_serializer=handler.response_serializer,
        )
