"""KB lifecycle inbound mTLS and method-authorization tests.

Certificates are generated into a temporary directory with the openssl CLI;
no key material is stored in the repository.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
from concurrent import futures
from pathlib import Path

import grpc
import pytest

_SERVICE_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, _SERVICE_ROOT)
sys.path.insert(0, os.path.join(_SERVICE_ROOT, "app", "generated"))

from app.api.grpc_auth import (
    KB_LIFECYCLE_METHODS,
    KBLifecycleAuthError,
    KBLifecycleAuthInterceptor,
    extract_verified_peer_identity,
    read_single_metadata,
    require_kb_business_principal,
    require_kb_lifecycle_principal,
)
from app.generated.kb.v1 import tenant_lifecycle_pb2 as lp_pb
from app.generated.kb.v1 import tenant_lifecycle_pb2_grpc as lp_grpc
from app.repositories.tenant_lifecycle import TRUSTED_TENANT_ACTOR
from app.services.tenant_lifecycle import (
    TenantKBLifecycleServicer,
    TenantLifecycleService,
)

TENANT_ID = "11111111-1111-1111-1111-111111111111"
OTHER_TENANT = "22222222-2222-2222-2222-222222222222"
COMMAND_ID = "33333333-3333-3333-3333-333333333333"


class FakeAbort(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code
        self.message = message


class FakeContext:
    def __init__(
        self,
        *,
        auth=None,
        identity_key="x509_subject_alternative_name",
        identities=(b"ani-governance",),
        metadata=(),
    ):
        self._auth = auth if auth is not None else {"transport_security_type": [b"ssl"]}
        self._identity_key = identity_key
        self._identities = identities
        self._metadata = metadata

    def auth_context(self):
        return self._auth

    def peer_identity_key(self):
        return self._identity_key

    def peer_identities(self):
        return self._identities

    def invocation_metadata(self):
        return self._metadata

    def abort(self, code, message):
        raise FakeAbort(code, message)


def _expect(code, fn, *args):
    with pytest.raises(KBLifecycleAuthError) as exc:
        fn(*args)
    assert exc.value.code == code


def test_extract_verified_peer_identity_rejects_non_tls_and_cn_only():
    _expect(
        grpc.StatusCode.UNAUTHENTICATED,
        extract_verified_peer_identity,
        FakeContext(auth={"transport_security_type": [b"insecure"]}),
    )
    _expect(
        grpc.StatusCode.UNAUTHENTICATED,
        extract_verified_peer_identity,
        FakeContext(identity_key="x509_subject_common_name"),
    )
    _expect(
        grpc.StatusCode.UNAUTHENTICATED,
        extract_verified_peer_identity,
        FakeContext(identities=(b"a", b"b")),
    )


def test_read_single_metadata_rejects_missing_duplicate_and_empty():
    for metadata in ((), (("x-ani-actor", "a"), ("x-ani-actor", "b")), (("x-ani-actor", ""),)):
        _expect(
            grpc.StatusCode.UNAUTHENTICATED,
            read_single_metadata,
            FakeContext(metadata=metadata),
            "x-ani-actor",
        )


def test_interceptor_requires_governance_for_business_methods():
    interceptor = KBLifecycleAuthInterceptor()
    details = type("Details", (), {"method": "/kb.v1.KBService/ListKBs"})()

    unary = grpc.unary_unary_rpc_method_handler(
        lambda request, context: "ok",
        request_deserializer=None,
        response_serializer=None,
    )
    wrapped = interceptor.intercept_service(lambda _: unary, details)
    with pytest.raises(FakeAbort) as exc:
        wrapped.unary_unary(None, FakeContext(identities=(b"ani-inference",)))
    assert exc.value.code == grpc.StatusCode.PERMISSION_DENIED
    assert wrapped.unary_unary(None, FakeContext()) == "ok"

    streaming = grpc.unary_stream_rpc_method_handler(
        lambda request, context: iter(("ok",)),
        request_deserializer=None,
        response_serializer=None,
    )
    wrapped_stream = interceptor.intercept_service(lambda _: streaming, details)
    with pytest.raises(FakeAbort) as stream_exc:
        list(wrapped_stream.unary_stream(None, FakeContext(identities=(b"ani-inference",))))
    assert stream_exc.value.code == grpc.StatusCode.PERMISSION_DENIED


def test_require_business_principal_accepts_only_governance():
    assert require_kb_business_principal(FakeContext()) == "ani-governance"
    _expect(
        grpc.StatusCode.PERMISSION_DENIED,
        require_kb_business_principal,
        FakeContext(identities=(b"ani-inference",)),
    )
    _expect(
        grpc.StatusCode.UNAUTHENTICATED,
        require_kb_business_principal,
        FakeContext(auth={"transport_security_type": [b"insecure"]}),
    )


def test_require_principal_accepts_only_exact_governance_identity():
    context = FakeContext(
        metadata=(
            ("x-ani-actor", TRUSTED_TENANT_ACTOR),
            ("x-ani-tenant-id", TENANT_ID),
        )
    )
    principal = require_kb_lifecycle_principal(
        context, "/kb.v1.TenantKBLifecycleService/CheckTenantKBDisposition", TENANT_ID
    )
    assert principal.identity == "ani-governance"
    assert principal.tenant_id == TENANT_ID

    other = FakeContext(
        identities=(b"ani-inference",),
        metadata=(
            ("x-ani-actor", TRUSTED_TENANT_ACTOR),
            ("x-ani-tenant-id", TENANT_ID),
        ),
    )
    _expect(
        grpc.StatusCode.PERMISSION_DENIED,
        require_kb_lifecycle_principal,
        other,
        "/kb.v1.TenantKBLifecycleService/CheckTenantKBDisposition",
        TENANT_ID,
    )


def test_require_principal_rejects_actor_tenant_and_request_mismatch():
    valid_metadata = (
        ("x-ani-actor", TRUSTED_TENANT_ACTOR),
        ("x-ani-tenant-id", TENANT_ID),
    )
    _expect(
        grpc.StatusCode.PERMISSION_DENIED,
        require_kb_lifecycle_principal,
        FakeContext(metadata=(("x-ani-actor", "someone"), ("x-ani-tenant-id", TENANT_ID))),
        "/kb.v1.TenantKBLifecycleService/CheckTenantKBDisposition",
        TENANT_ID,
    )
    _expect(
        grpc.StatusCode.UNAUTHENTICATED,
        require_kb_lifecycle_principal,
        FakeContext(metadata=(("x-ani-actor", TRUSTED_TENANT_ACTOR), ("x-ani-tenant-id", "bad"))),
        "/kb.v1.TenantKBLifecycleService/CheckTenantKBDisposition",
        TENANT_ID,
    )
    _expect(
        grpc.StatusCode.INVALID_ARGUMENT,
        require_kb_lifecycle_principal,
        FakeContext(metadata=valid_metadata),
        "/kb.v1.TenantKBLifecycleService/CheckTenantKBDisposition",
        "not-a-uuid",
    )
    _expect(
        grpc.StatusCode.PERMISSION_DENIED,
        require_kb_lifecycle_principal,
        FakeContext(metadata=valid_metadata),
        "/kb.v1.TenantKBLifecycleService/CheckTenantKBDisposition",
        OTHER_TENANT,
    )


def _openssl(tmp_path: Path, *args: str) -> None:
    subprocess.run(
        ["openssl", *args],
        cwd=tmp_path,
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


@pytest.fixture(scope="module")
def tls_material(tmp_path_factory):
    if shutil.which("openssl") is None:
        pytest.skip("openssl CLI is required for TLS tests")
    tmp_path = tmp_path_factory.mktemp("kb-tls")
    _openssl(
        tmp_path, "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
        "-keyout", "ca.key", "-out", "ca.crt", "-days", "1", "-subj", "/CN=kb-test-ca",
    )
    _openssl(
        tmp_path, "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
        "-keyout", "server.key", "-out", "server.csr", "-subj", "/CN=kb.test",
    )
    (tmp_path / "server.ext").write_text(
        "subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n",
        encoding="utf-8",
    )
    _openssl(
        tmp_path, "x509", "-req", "-in", "server.csr", "-CA", "ca.crt", "-CAkey", "ca.key",
        "-CAcreateserial", "-out", "server.crt", "-days", "1", "-sha256", "-extfile", "server.ext",
    )
    for name, dns in (("client", "ani-governance"), ("other", "other-service")):
        _openssl(
            tmp_path, "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
            "-keyout", f"{name}.key", "-out", f"{name}.csr", "-subj", f"/CN={dns}",
        )
        (tmp_path / f"{name}.ext").write_text(
            f"subjectAltName=DNS:{dns}\nextendedKeyUsage=clientAuth\n", encoding="utf-8"
        )
        _openssl(
            tmp_path, "x509", "-req", "-in", f"{name}.csr", "-CA", "ca.crt", "-CAkey",
            "ca.key", "-CAcreateserial", "-out", f"{name}.crt", "-days", "1", "-sha256",
            "-extfile", f"{name}.ext",
        )
    return tmp_path


def _server_credentials(tls_material: Path):
    return grpc.ssl_server_credentials(
        (((tls_material / "server.key").read_bytes(), (tls_material / "server.crt").read_bytes()),),
        root_certificates=(tls_material / "ca.crt").read_bytes(),
        require_client_auth=True,
    )


def _channel(tls_material: Path, port: int, identity: str = "client"):
    credentials = grpc.ssl_channel_credentials(
        root_certificates=(tls_material / "ca.crt").read_bytes(),
        private_key=(tls_material / f"{identity}.key").read_bytes(),
        certificate_chain=(tls_material / f"{identity}.crt").read_bytes(),
    )
    return grpc.secure_channel(
        f"127.0.0.1:{port}",
        credentials,
        options=(("grpc.ssl_target_name_override", "localhost"),),
    )


@pytest.fixture
def lifecycle_server(tls_material):
    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=4),
        interceptors=(KBLifecycleAuthInterceptor(),),
    )
    lp_grpc.add_TenantKBLifecycleServiceServicer_to_server(
        TenantKBLifecycleServicer(TenantLifecycleService(pool=None)), server
    )
    port = server.add_secure_port("127.0.0.1:0", _server_credentials(tls_material))
    assert port
    server.start()
    yield port
    server.stop(grace=None)


def _call_get(channel, metadata):
    stub = lp_grpc.TenantKBLifecycleServiceStub(channel)
    return stub.GetComponentCommand(
        lp_pb.GetComponentCommandRequest(
            resource_tenant_id=TENANT_ID, command_id=COMMAND_ID
        ),
        metadata=metadata,
    )


def test_plaintext_client_cannot_reach_lifecycle(lifecycle_server):
    channel = grpc.insecure_channel(f"127.0.0.1:{lifecycle_server}")
    try:
        with pytest.raises(grpc.RpcError) as exc:
            _call_get(channel, ())
    finally:
        channel.close()
    assert exc.value.code() in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.INTERNAL)


def test_other_service_certificate_is_denied(tls_material, lifecycle_server):
    channel = _channel(tls_material, lifecycle_server, "other")
    try:
        with pytest.raises(grpc.RpcError) as exc:
            _call_get(
                channel,
                (("x-ani-actor", TRUSTED_TENANT_ACTOR), ("x-ani-tenant-id", TENANT_ID)),
            )
    finally:
        channel.close()
    assert exc.value.code() == grpc.StatusCode.PERMISSION_DENIED
    assert "KB_LIFECYCLE_CALLER_DENIED" in exc.value.details()


def test_missing_actor_is_unauthenticated(tls_material, lifecycle_server):
    channel = _channel(tls_material, lifecycle_server)
    try:
        with pytest.raises(grpc.RpcError) as exc:
            _call_get(channel, (("x-ani-tenant-id", TENANT_ID),))
    finally:
        channel.close()
    assert exc.value.code() == grpc.StatusCode.UNAUTHENTICATED


def test_tenant_mismatch_is_denied(tls_material, lifecycle_server):
    channel = _channel(tls_material, lifecycle_server)
    try:
        with pytest.raises(grpc.RpcError) as exc:
            _call_get(
                channel,
                (("x-ani-actor", TRUSTED_TENANT_ACTOR), ("x-ani-tenant-id", OTHER_TENANT)),
            )
    finally:
        channel.close()
    assert exc.value.code() == grpc.StatusCode.PERMISSION_DENIED
    assert "KB_LIFECYCLE_TENANT_MISMATCH" in exc.value.details()


def test_unlisted_lifecycle_method_is_denied(tls_material):
    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=2),
        interceptors=(KBLifecycleAuthInterceptor(),),
    )

    def echo(request, context):
        return b"unexpected"

    server.add_generic_rpc_handlers(
        (
            grpc.method_handlers_generic_handler(
                "kb.v1.TenantKBLifecycleService",
                {
                    "Unlisted": grpc.unary_unary_rpc_method_handler(
                        echo,
                        request_deserializer=lambda value: value,
                        response_serializer=lambda value: value,
                    )
                },
            ),
        )
    )
    port = server.add_secure_port("127.0.0.1:0", _server_credentials(tls_material))
    server.start()
    try:
        channel = _channel(tls_material, port)
        try:
            call = channel.unary_unary("/kb.v1.TenantKBLifecycleService/Unlisted")
            with pytest.raises(grpc.RpcError) as exc:
                call(
                    b"",
                    metadata=(
                        ("x-ani-actor", TRUSTED_TENANT_ACTOR),
                        ("x-ani-tenant-id", TENANT_ID),
                    ),
                )
        finally:
            channel.close()
        assert exc.value.code() == grpc.StatusCode.PERMISSION_DENIED
        assert "KB_LIFECYCLE_METHOD_NOT_AUTHORIZED" in exc.value.details()
    finally:
        server.stop(grace=None)


def test_whitelist_contains_exactly_the_five_lifecycle_methods():
    assert KB_LIFECYCLE_METHODS == {
        "/kb.v1.TenantKBLifecycleService/CheckTenantKBDisposition",
        "/kb.v1.TenantKBLifecycleService/FenceTenantKB",
        "/kb.v1.TenantKBLifecycleService/DrainTenantKB",
        "/kb.v1.TenantKBLifecycleService/DisposeTenantKB",
        "/kb.v1.TenantKBLifecycleService/GetComponentCommand",
    }


def test_debug_tasks_route_is_gone():
    fastapi_testclient = pytest.importorskip("fastapi.testclient")
    main = pytest.importorskip("main")
    client = fastapi_testclient.TestClient(main.app)
    assert client.get("/debug/tasks").status_code == 404
    assert client.get("/health").status_code == 200


def test_grpc_credentials_require_complete_tls_material(monkeypatch):
    main = pytest.importorskip("main")
    monkeypatch.setattr(main.settings, "grpc_tls_ca_file", "")
    monkeypatch.setattr(main.settings, "grpc_tls_cert_file", "/tmp/cert.pem")
    monkeypatch.setattr(main.settings, "grpc_tls_key_file", "/tmp/key.pem")
    with pytest.raises(RuntimeError):
        main._grpc_server_credentials()
