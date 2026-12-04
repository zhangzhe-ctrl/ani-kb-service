"""Tests for the inference-service gRPC client (kb-inference-migration-plan §三).

Covers the local validation gates (UUID / base_url), the mTLS configuration
contract (never silently degrade to plaintext or disable verification) and the
gRPC error mapping of ``ResolveInternalEndpoint``. A fake stub is injected, so
no real gRPC server is required.
"""
import os
import sys

import grpc
import pytest

_SERVICE_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, _SERVICE_ROOT)
sys.path.insert(0, os.path.join(_SERVICE_ROOT, "app", "generated"))

from app.inference_service import client as inf_client
from app.inference_service.client import (
    InferenceServiceClientError,
    InferenceServiceGRPCClient,
    InferenceServiceNotFoundError,
    InferenceServiceNotReadyError,
    ResolvedEndpoint,
    validate_base_url,
    validate_inference_service_id,
)

SERVICE_ID = "aaaaaaaa-0000-0000-0000-00000000c4a7"
TENANT_ID = "11111111-1111-1111-1111-111111111111"


# ── fakes ────────────────────────────────────────────────────────────────────


class _FakeStub:
    """Stands in for InferenceServiceManagerStub.

    ``script`` is a list consumed in order; each entry is either an exception
    to raise or a ``ResolveInternalEndpointResponse`` to return.
    """

    def __init__(self, script):
        self._script = list(script)
        self.calls = []

    async def ResolveInternalEndpoint(self, request, **kwargs):
        self.calls.append((request, kwargs))
        item = self._script.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


def _rpc_error(code, details="boom"):
    return grpc.aio.AioRpcError(code, None, None, details)


def _make_client(script, *, not_ready_retries=1):
    """Build a client with an injected fake stub (no real channel)."""
    client = InferenceServiceGRPCClient(addr="fake:19090", not_ready_retries=not_ready_retries)
    client._channel = object()  # skip _build_channel
    client._stub = _FakeStub(script)
    return client


def _ok_response(**overrides):
    fields = dict(
        base_url="http://ani-inference:8000/v1",
        served_model_name="qwen2.5-7b",
        inference_service_id=SERVICE_ID,
        model_version_id="mv-123",
    )
    fields.update(overrides)
    return inf_client._pb.ResolveInternalEndpointResponse(**fields)


# ── validate_inference_service_id ────────────────────────────────────────────


def test_service_id_rejects_empty():
    with pytest.raises(InferenceServiceClientError, match="inference_service_id is required"):
        validate_inference_service_id("")


def test_service_id_rejects_whitespace_only():
    with pytest.raises(InferenceServiceClientError, match="inference_service_id is required"):
        validate_inference_service_id("   ")


def test_service_id_rejects_model_name():
    """模型名绝不被当成版本 UUID（不猜版本）。"""
    with pytest.raises(InferenceServiceClientError, match="is not a valid UUID"):
        validate_inference_service_id("qwen2.5-7b")


def test_service_id_rejects_truncated_uuid():
    with pytest.raises(InferenceServiceClientError, match="is not a valid UUID"):
        validate_inference_service_id("aaaaaaaa-0000-0000-0000")


def test_service_id_normalizes_case_and_whitespace():
    assert (
        validate_inference_service_id("  AAAAAAAA-0000-0000-0000-00000000C4A7 ")
        == SERVICE_ID
    )


# ── validate_base_url ────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "bad",
    ["", "ani-inference:8000/v1", "ftp://host/v1", "/v1", "http:///v1"],
)
def test_base_url_rejects_malformed(bad):
    with pytest.raises(InferenceServiceClientError, match="invalid base_url"):
        validate_base_url(bad)


def test_base_url_requires_v1_suffix():
    with pytest.raises(InferenceServiceClientError, match="must include '/v1'"):
        validate_base_url("https://host/v1/chat")


def test_base_url_strips_trailing_slash():
    assert validate_base_url("https://host:8443/v1/") == "https://host:8443/v1"


# ── channel construction (mTLS contract) ─────────────────────────────────────


def test_channel_plaintext_when_no_certs_and_no_tls_name(monkeypatch):
    """dev 模式：既无证书也无 TLS 名 → 明文 channel（部署必须挂证书）。"""
    seen = {}

    def _fake_insecure(addr):
        seen["addr"] = addr
        return "insecure-channel"

    monkeypatch.setattr(grpc.aio, "insecure_channel", _fake_insecure)
    client = InferenceServiceGRPCClient(addr="host:19090")

    assert client._build_channel() == "insecure-channel"
    assert seen["addr"] == "host:19090"


def test_channel_rejects_tls_name_without_cert_dir():
    """配了 TLS 名却没有证书目录 → 报错，不静默降级成明文。"""
    client = InferenceServiceGRPCClient(addr="host:19090", tls_name="ani-inference.internal")

    with pytest.raises(InferenceServiceClientError, match="without mTLS cert dir"):
        client._build_channel()


def test_channel_reports_missing_cert_files(tmp_path):
    """证书目录缺文件 → 列出缺失文件，不关闭校验也不走明文。"""
    (tmp_path / "ca.crt").write_text("x")
    client = InferenceServiceGRPCClient(
        addr="host:19090", tls_name="ani-inference.internal", cert_dir=str(tmp_path)
    )

    with pytest.raises(InferenceServiceClientError, match="missing") as exc:
        client._build_channel()
    message = str(exc.value)
    assert "tls.crt" in message
    assert "tls.key" in message


def test_channel_requires_tls_name_with_certs(tmp_path):
    """有证书但无 TLS 名（ssl_target_name_override）→ 报错。"""
    for name in ("ca.crt", "tls.crt", "tls.key"):
        (tmp_path / name).write_text("x")
    client = InferenceServiceGRPCClient(addr="host:19090", cert_dir=str(tmp_path))

    with pytest.raises(InferenceServiceClientError, match="requires a server TLS name"):
        client._build_channel()


# ── resolve_endpoint ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_resolve_endpoint_returns_snapshot():
    client = _make_client([_ok_response()])

    resolved = await client.resolve_endpoint(
        inference_service_id=SERVICE_ID, tenant_id=TENANT_ID
    )

    assert resolved == ResolvedEndpoint(
        base_url="http://ani-inference:8000/v1",
        served_model_name="qwen2.5-7b",
        inference_service_id=SERVICE_ID,
        model_version_id="mv-123",
    )
    request, kwargs = client._stub.calls[0]
    assert request.inference_service_id == SERVICE_ID
    assert ("x-ani-tenant-id", TENANT_ID) in kwargs["metadata"]


@pytest.mark.asyncio
async def test_resolve_endpoint_falls_back_to_requested_id():
    """响应缺 inference_service_id 时沿用请求的 UUID（不凭空造 id）。"""
    client = _make_client([_ok_response(inference_service_id="")])

    resolved = await client.resolve_endpoint(
        inference_service_id=SERVICE_ID, tenant_id=TENANT_ID
    )

    assert resolved.inference_service_id == SERVICE_ID


@pytest.mark.asyncio
async def test_resolve_endpoint_rejects_invalid_response_base_url():
    client = _make_client([_ok_response(base_url="")])

    with pytest.raises(InferenceServiceClientError, match="invalid base_url"):
        await client.resolve_endpoint(
            inference_service_id=SERVICE_ID, tenant_id=TENANT_ID
        )


@pytest.mark.asyncio
async def test_resolve_endpoint_requires_tenant():
    client = _make_client([_ok_response()])

    with pytest.raises(InferenceServiceClientError, match="tenant_id is required"):
        await client.resolve_endpoint(inference_service_id=SERVICE_ID, tenant_id=" ")

    assert client._stub.calls == []


@pytest.mark.asyncio
async def test_resolve_endpoint_validates_uuid_before_rpc():
    client = _make_client([_ok_response()])

    with pytest.raises(InferenceServiceClientError, match="is not a valid UUID"):
        await client.resolve_endpoint(
            inference_service_id="qwen2.5-7b", tenant_id=TENANT_ID
        )

    assert client._stub.calls == []


@pytest.mark.asyncio
async def test_resolve_endpoint_maps_not_found():
    client = _make_client([_rpc_error(grpc.StatusCode.NOT_FOUND, "no deployment")])

    with pytest.raises(InferenceServiceNotFoundError, match="no deployment"):
        await client.resolve_endpoint(
            inference_service_id=SERVICE_ID, tenant_id=TENANT_ID
        )


@pytest.mark.asyncio
async def test_resolve_endpoint_retries_unavailable_once(monkeypatch):
    """UNAVAILABLE 是发布窗口抖动：sleep 0.5s 后重试一次即成功。"""
    slept = []

    async def _fake_sleep(seconds):
        slept.append(seconds)

    monkeypatch.setattr(inf_client.asyncio, "sleep", _fake_sleep)
    client = _make_client(
        [_rpc_error(grpc.StatusCode.UNAVAILABLE, "starting"), _ok_response()]
    )

    resolved = await client.resolve_endpoint(
        inference_service_id=SERVICE_ID, tenant_id=TENANT_ID
    )

    assert resolved.served_model_name == "qwen2.5-7b"
    assert len(client._stub.calls) == 2
    assert slept == [0.5]


@pytest.mark.asyncio
async def test_resolve_endpoint_raises_not_ready_after_retry(monkeypatch):
    slept = []

    async def _fake_sleep(seconds):
        slept.append(seconds)

    monkeypatch.setattr(inf_client.asyncio, "sleep", _fake_sleep)
    client = _make_client([
        _rpc_error(grpc.StatusCode.UNAVAILABLE, "starting"),
        _rpc_error(grpc.StatusCode.UNAVAILABLE, "still starting"),
    ])

    with pytest.raises(InferenceServiceNotReadyError, match="is not ready"):
        await client.resolve_endpoint(
            inference_service_id=SERVICE_ID, tenant_id=TENANT_ID
        )

    assert len(client._stub.calls) == 2
    assert slept == [0.5]


@pytest.mark.asyncio
async def test_resolve_endpoint_maps_invalid_argument():
    client = _make_client([_rpc_error(grpc.StatusCode.INVALID_ARGUMENT, "bad id")])

    with pytest.raises(InferenceServiceClientError, match="rejected inference_service_id") as exc:
        await client.resolve_endpoint(
            inference_service_id=SERVICE_ID, tenant_id=TENANT_ID
        )

    assert exc.value.status_code == grpc.StatusCode.INVALID_ARGUMENT.value[0]


@pytest.mark.asyncio
async def test_resolve_endpoint_maps_other_codes():
    client = _make_client([_rpc_error(grpc.StatusCode.INTERNAL, "db exploded")])

    with pytest.raises(InferenceServiceClientError, match="db exploded") as exc:
        await client.resolve_endpoint(
            inference_service_id=SERVICE_ID, tenant_id=TENANT_ID
        )

    assert exc.value.status_code == grpc.StatusCode.INTERNAL.value[0]
