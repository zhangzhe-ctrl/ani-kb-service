"""S3-KB-CONTROL unit tests (lifecycle gate, precheck, drain, KB_CREATE).

These tests deliberately opt out of the legacy autouse gate stub in
tests/conftest.py and exercise the real gate/service behavior with dedicated
fakes. No real PostgreSQL/Milvus/RustFS is required.
"""
from __future__ import annotations

import json
import os
import sys
import uuid
from concurrent import futures
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import grpc
import pytest

_SERVICE_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, _SERVICE_ROOT)
sys.path.insert(0, os.path.join(_SERVICE_ROOT, "app", "generated"))

from app.api.grpc_server import KBServiceServicer, _vector_store_name
from app.consumers.parse_consumer import ParseConsumer
from app.consumers.rebuild_consumer import RebuildConsumer
from app.core.config import settings
from app.generated.kb.v1 import kb_service_pb2 as kb_pb
from app.generated.kb.v1 import tenant_lifecycle_pb2 as lp_pb
from app.generated.kb.v1 import tenant_lifecycle_pb2_grpc as lp_grpc
from app.outbox.dispatcher import OutboxDispatcher
from app.repositories import kb_disposal as disposal_repo
from app.repositories import tenant_lifecycle as repo
from app.services.tenant_lifecycle import (
    TenantKBLifecycleServicer,
    TenantLifecycleService,
)

TENANT_ID = "11111111-1111-1111-1111-111111111111"
OTHER_TENANT = "99999999-9999-9999-9999-999999999999"
KB_ID = "22222222-2222-2222-2222-222222222222"
DOC_ID = "33333333-3333-3333-3333-333333333333"
COMMAND_ID = "44444444-4444-4444-4444-444444444444"
OPERATION_ID = "55555555-5555-5555-5555-555555555555"
SCOPE = settings.kb_tenant_scope_key

KB_ROW = {
    "id": KB_ID,
    "tenant_id": TENANT_ID,
    "name": "kb",
    "description": "",
    "embedding_model": "bge-m3",
    "chunk_size": 1024,
    "top_k": 5,
    "score_threshold": 0.0,
    "retrieval_mode": "hybrid",
    "default_inference_service": "",
    "status": "active",
    "doc_count": 0,
    "vector_store_id": "kb_22222222222222222222222222222222",
    "created_at": None,
    "updated_at": None,
}


class _Pool:
    def __init__(self, conn=None):
        self._conn = conn or _GateConn()

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


class _GateConn:
    """Minimal asyncpg-like conn for grpc_server gate rejection paths."""

    def __init__(self):
        self.executed: list[str] = []

    def transaction(self):
        @asynccontextmanager
        async def _tx():
            yield self

        return _tx()

    async def execute(self, sql, *args):
        self.executed.append(sql)
        return "UPDATE 1"

    async def fetchrow(self, sql, *args):
        if "FROM knowledge_bases" in sql:
            return dict(KB_ROW)
        return None

    async def fetch(self, sql, *args):
        return []

    async def fetchval(self, sql, *args):
        return 0


class _Ctx:
    def __init__(self, metadata=None):
        self._metadata = metadata or []
        self.aborted: tuple | None = None

    def invocation_metadata(self):
        return self._metadata

    def abort(self, code, message):
        self.aborted = (code, message)
        raise RuntimeError(f"aborted: {code} {message}")


class _FakeVectorStore:
    def __init__(self, present: bool):
        self.present = present
        self.probes: list[str] = []

    async def has_collection(self, *, name):
        self.probes.append(name)
        return self.present


class _FakeObjectStore:
    presign_ttl_seconds = 900

    def __init__(self, names=None, versioning="Off"):
        self.names = names or []
        self.prefixes: list[str] = []
        self._versioning = versioning

    async def list_object_names(self, *, prefix):
        self.prefixes.append(prefix)
        return list(self.names)

    async def bucket_versioning_state(self):
        return self._versioning

    async def presigned_put_object(self, *, key):
        return f"https://rustfs.example/{key}?sig=x"


def _command_pb(*, disposition=lp_pb.DATA_DISPOSITION_PURGE):
    command = lp_pb.TenantComponentCommand(
        resource_tenant_id=TENANT_ID,
        command_id=COMMAND_ID,
        component_code="KB_ASSETS",
        scope_key=SCOPE,
        operation_id=OPERATION_ID,
        disposition=disposition,
        retention_ref="policy/ref",
    )
    return command


def _command_row(phase="ACCEPTED"):
    return {
        "command_id": uuid.UUID(COMMAND_ID),
        "tenant_id": uuid.UUID(TENANT_ID),
        "scope": SCOPE,
        "operation_id": uuid.UUID(OPERATION_ID),
        "action": "FENCE",
        "input_fingerprint": b"x",
        "request_payload": {},
        "phase": phase,
        "owner_phase": None,
        "effect": None,
        "reason_code": "",
        "reason_message": "",
        "retryable": True,
        "result_ref": None,
        "cursor": None,
        "observed_at": datetime.now(timezone.utc),
        "updated_at": datetime.now(timezone.utc),
    }


# ── proto surface ───────────────────────────────────────────────────────────


def test_migration_015_declares_control_schema():
    migration = os.path.join(
        _SERVICE_ROOT, "migrations", "015_kb_tenant_lifecycle.sql"
    )
    with open(migration, encoding="utf-8") as fh:
        sql = fh.read()
    for table in (
        "kb_tenant_fences",
        "kb_tenant_commands",
        "kb_upload_issues",
        "kb_tenant_work",
    ):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in sql
    # KB_CREATE target identity / recovery columns and the work journal.
    for column in (
        "vector_backend_ref",
        "collection_name",
        "create_stage",
        "create_attempt_count",
        "create_outcome",
        "original_operation_id",
        "request_fingerprint",
    ):
        assert column in sql
    assert "ADD COLUMN IF NOT EXISTS cancelled_at" in sql
    assert "UNIQUE (tenant_id, kind, original_id)" in sql


def test_proto_service_and_field_numbers():
    service = lp_pb.DESCRIPTOR.services_by_name["TenantKBLifecycleService"]
    assert set(service.methods_by_name) == {
        "CheckTenantKBDisposition",
        "FenceTenantKB",
        "DrainTenantKB",
        "DisposeTenantKB",
        "GetComponentCommand",
    }
    command = lp_pb.TenantComponentCommand.DESCRIPTOR
    assert [f.number for f in command.fields] == list(range(1, 11))
    result = lp_pb.TenantComponentResult.DESCRIPTOR
    assert [f.number for f in result.fields] == list(range(1, 16))
    get = lp_pb.GetComponentCommandRequest.DESCRIPTOR
    assert get.fields_by_name["resource_tenant_id"].number == 1
    assert get.fields_by_name["command_id"].number == 2
    check = lp_pb.CheckTenantKBDispositionRequest.DESCRIPTOR
    assert [f.number for f in check.fields] == [1, 2, 3, 4]


# ── trusted identity ────────────────────────────────────────────────────────


@pytest.fixture
def lifecycle_server():
    service = TenantLifecycleService(pool=None)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    lp_grpc.add_TenantKBLifecycleServiceServicer_to_server(
        TenantKBLifecycleServicer(service), server
    )
    port = server.add_insecure_port("[::]:0")
    server.start()
    yield f"localhost:{port}"
    server.stop(grace=None)


def test_lifecycle_rpc_requires_trusted_actor(lifecycle_server):
    stub = lp_grpc.TenantKBLifecycleServiceStub(
        grpc.insecure_channel(lifecycle_server)
    )
    with pytest.raises(grpc.RpcError) as exc:
        stub.GetComponentCommand(
            lp_pb.GetComponentCommandRequest(
                resource_tenant_id=TENANT_ID, command_id=COMMAND_ID
            )
        )
    assert exc.value.code() == grpc.StatusCode.PERMISSION_DENIED
    assert "TRUSTED_GOVERNANCE_IDENTITY_REQUIRED" in exc.value.details()


def test_lifecycle_rpc_rejects_tenant_mismatch(lifecycle_server):
    stub = lp_grpc.TenantKBLifecycleServiceStub(
        grpc.insecure_channel(lifecycle_server)
    )
    with pytest.raises(grpc.RpcError) as exc:
        stub.GetComponentCommand(
            lp_pb.GetComponentCommandRequest(
                resource_tenant_id=TENANT_ID, command_id=COMMAND_ID
            ),
            metadata=(
                ("x-ani-actor", repo.TRUSTED_TENANT_ACTOR),
                ("x-ani-tenant-id", OTHER_TENANT),
            ),
        )
    assert exc.value.code() == grpc.StatusCode.PERMISSION_DENIED
    assert "TRUSTED_TENANT_MISMATCH" in exc.value.details()


# ── precheck ────────────────────────────────────────────────────────────────


def _patch_check_inventory(
    monkeypatch,
    *,
    kbs,
    docs=0,
    works=None,
    issues=None,
):
    async def list_kbs(conn, *, tenant_id):
        return kbs

    async def count_docs(conn, *, tenant_id):
        return docs

    async def list_work(conn, *, tenant_id):
        return works or []

    async def list_issues(conn, *, tenant_id):
        return issues or []

    monkeypatch.setattr(repo, "list_kbs_for_disposition", list_kbs)
    monkeypatch.setattr(repo, "count_documents_for_disposition", count_docs)
    monkeypatch.setattr(repo, "list_tenant_work", list_work)
    monkeypatch.setattr(repo, "list_pending_upload_issues", list_issues)


@pytest.mark.asyncio
async def test_check_retain_with_assets_is_unsupported(monkeypatch):
    _patch_check_inventory(
        monkeypatch,
        kbs=[{"id": KB_ID, "vector_store_id": "kb_coll"}],
        docs=1,
    )
    service = TenantLifecycleService(
        pool=_Pool(),
        vector_store=_FakeVectorStore(present=True),
        object_store=_FakeObjectStore(names=["22222/doc"]),
    )
    response = await service.check_disposition(
        resource_tenant_id=TENANT_ID,
        scope_key=SCOPE,
        disposition=lp_pb.DATA_DISPOSITION_RETAIN,
    )
    assert response.supported is False
    assert response.reason_code == repo.RETENTION_UNSUPPORTED
    assert response.asset_count >= 2


@pytest.mark.asyncio
async def test_check_retain_empty_is_supported(monkeypatch):
    _patch_check_inventory(monkeypatch, kbs=[], docs=0)
    service = TenantLifecycleService(
        pool=_Pool(),
        vector_store=_FakeVectorStore(present=False),
        object_store=_FakeObjectStore(names=[]),
    )
    response = await service.check_disposition(
        resource_tenant_id=TENANT_ID,
        scope_key=SCOPE,
        disposition=lp_pb.DATA_DISPOSITION_RETAIN,
    )
    assert response.supported is True
    assert response.reason_code == ""
    assert response.asset_count == 0
    assert response.unknown is False


@pytest.mark.asyncio
async def test_check_purge_requires_verified_upload_quiescence(monkeypatch):
    _patch_check_inventory(
        monkeypatch, kbs=[{"id": KB_ID, "vector_store_id": "kb_coll"}]
    )
    monkeypatch.setattr(settings, "kb_upload_close_legacy_max_ttl_seconds", 0)
    monkeypatch.setattr(
        settings, "kb_upload_close_max_request_duration_seconds", 0.0
    )
    monkeypatch.setattr(
        settings, "kb_upload_close_max_request_duration_verified", False
    )
    service = TenantLifecycleService(
        pool=_Pool(),
        vector_store=_FakeVectorStore(present=True),
        object_store=_FakeObjectStore(names=[]),
    )
    response = await service.check_disposition(
        resource_tenant_id=TENANT_ID,
        scope_key=SCOPE,
        disposition=lp_pb.DATA_DISPOSITION_PURGE,
    )
    assert response.supported is False
    assert response.reason_code == repo.UPLOADS_NOT_QUIESCED
    assert response.unknown is False


@pytest.mark.asyncio
async def test_check_legacy_missing_vector_store_id_is_unknown(monkeypatch):
    _patch_check_inventory(
        monkeypatch, kbs=[{"id": KB_ID, "vector_store_id": None}]
    )
    service = TenantLifecycleService(
        pool=_Pool(),
        vector_store=_FakeVectorStore(present=False),
        object_store=_FakeObjectStore(names=[]),
    )
    response = await service.check_disposition(
        resource_tenant_id=TENANT_ID,
        scope_key=SCOPE,
        disposition=lp_pb.DATA_DISPOSITION_PURGE,
    )
    assert response.supported is False
    assert response.unknown is True
    assert response.reason_code == repo.ORIGINAL_TARGET_UNKNOWN


@pytest.mark.asyncio
async def test_check_purge_versioned_bucket_is_unsupported(monkeypatch):
    _patch_check_inventory(
        monkeypatch, kbs=[{"id": KB_ID, "vector_store_id": "kb_coll"}]
    )
    service = TenantLifecycleService(
        pool=_Pool(),
        vector_store=_FakeVectorStore(present=True),
        object_store=_FakeObjectStore(names=[], versioning="Enabled"),
    )
    response = await service.check_disposition(
        resource_tenant_id=TENANT_ID,
        scope_key=SCOPE,
        disposition=lp_pb.DATA_DISPOSITION_PURGE,
    )
    assert response.supported is False
    assert response.reason_code == (
        disposal_repo.OBJECT_VERSION_RETIREMENT_UNSUPPORTED
    )
    assert response.unknown is False


@pytest.mark.asyncio
async def test_check_purge_versioning_query_unknown_is_unknown(monkeypatch):
    _patch_check_inventory(
        monkeypatch, kbs=[{"id": KB_ID, "vector_store_id": "kb_coll"}]
    )

    class _RaisingObjectStore(_FakeObjectStore):
        async def bucket_versioning_state(self):
            raise RuntimeError("rustfs unavailable")

    service = TenantLifecycleService(
        pool=_Pool(),
        vector_store=_FakeVectorStore(present=True),
        object_store=_RaisingObjectStore(names=[]),
    )
    response = await service.check_disposition(
        resource_tenant_id=TENANT_ID,
        scope_key=SCOPE,
        disposition=lp_pb.DATA_DISPOSITION_PURGE,
    )
    assert response.supported is False
    assert response.unknown is True
    assert response.reason_code == repo.ORIGINAL_TARGET_UNKNOWN


@pytest.mark.asyncio
async def test_check_scope_mismatch_is_rejected(monkeypatch):
    _patch_check_inventory(monkeypatch, kbs=[])
    service = TenantLifecycleService(pool=_Pool())
    response = await service.check_disposition(
        resource_tenant_id=TENANT_ID,
        scope_key="other-scope",
        disposition=lp_pb.DATA_DISPOSITION_PURGE,
    )
    assert response.supported is False
    assert response.reason_code == repo.SCOPE_KEY_MISMATCH


# ── KB_CREATE recovery ──────────────────────────────────────────────────────


def _kb_create_work(stage="CREATE_DISPATCHING"):
    return {
        "work_id": str(uuid.uuid4()),
        "tenant_id": TENANT_ID,
        "kind": "KB_CREATE",
        "original_id": KB_ID,
        "owner_id": "owner-1",
        "epoch": 1,
        "state": "RUNNING",
        "kb_id": KB_ID,
        "collection_name": _vector_store_name(KB_ID),
        "create_stage": stage,
        "create_outcome": "NOT_ATTEMPTED",
        "create_attempt_count": 1,
    }


@pytest.mark.asyncio
async def test_recover_kb_create_present_records_present(monkeypatch):
    calls: list[tuple[str, dict]] = []

    async def record(conn, **kwargs):
        calls.append(("record", kwargs))
        return {}

    async def mark(conn, **kwargs):
        calls.append(("mark", kwargs))
        return {}

    monkeypatch.setattr(repo, "record_kb_collection_result_in_tx", record)
    monkeypatch.setattr(repo, "mark_kb_create_metadata_recorded_in_tx", mark)
    service = TenantLifecycleService(
        pool=_Pool(), vector_store=_FakeVectorStore(present=True)
    )
    await service.recover_kb_create(_kb_create_work())
    assert calls[0][0] == "record"
    assert calls[0][1]["result"]["outcome"] == "PRESENT"
    assert calls[1][0] == "mark"


@pytest.mark.asyncio
async def test_recover_kb_create_absent_is_unknown_not_absent(monkeypatch):
    calls: list[tuple[str, dict]] = []

    async def record(conn, **kwargs):
        calls.append(("record", kwargs))
        return {}

    async def mark(conn, **kwargs):
        calls.append(("mark", kwargs))
        return {}

    monkeypatch.setattr(repo, "record_kb_collection_result_in_tx", record)
    monkeypatch.setattr(repo, "mark_kb_create_metadata_recorded_in_tx", mark)
    service = TenantLifecycleService(
        pool=_Pool(), vector_store=_FakeVectorStore(present=False)
    )
    await service.recover_kb_create(_kb_create_work())
    assert len(calls) == 1
    assert calls[0][0] == "record"
    assert calls[0][1]["result"]["outcome"] == "UNKNOWN"
    assert calls[0][1]["result"]["outcome"] != "ABSENT"


# ── Fence/Drain/Dispose command flow ────────────────────────────────────────


@pytest.mark.asyncio
async def test_fence_acceptance_creates_fence_for_empty_tenant(monkeypatch):
    """Fence must work before any KB acceptance created the fence row."""
    executed: list[str] = []

    class _Conn:
        async def execute(self, sql, *args):
            executed.append(sql)
            return "UPDATE 1"

        async def fetchrow(self, sql, *args):
            if "FROM kb_tenant_commands" in sql:
                return None
            if "INSERT INTO kb_tenant_commands" in sql:
                return _command_row(phase="ACCEPTED")
            return None

    async def lock_fence(conn, *, tenant_id, scope_key=None):
        return {
            "tenant_id": tenant_id,
            "scope_key": scope_key or SCOPE,
            "state": "OPEN",
            "close_operation_id": None,
            "disposition": None,
            "retention_ref": None,
            "retention_until": None,
            "fenced_at": None,
        }

    monkeypatch.setattr(repo, "lock_tenant_fence", lock_fence)
    normalized = {
        "command_id": COMMAND_ID,
        "tenant_id": TENANT_ID,
        "scope_key": SCOPE,
        "operation_id": OPERATION_ID,
        "component_code": "KB_ASSETS",
        "input_fingerprint": b"fingerprint",
        "request_payload": {"command_id": COMMAND_ID},
        "disposition": "PURGE",
        "retention_ref": "policy/ref",
        "retention_until": None,
    }
    row = await repo.accept_command_in_tx(_Conn(), command=normalized, action="FENCE")
    assert row["phase"] == "ACCEPTED"
    assert any("UPDATE kb_tenant_fences" in sql for sql in executed)


@pytest.mark.asyncio
async def test_fence_command_is_succeeded_fenced(monkeypatch):
    calls: list[str] = []

    async def accept(conn, *, command, action):
        return _command_row(phase="ACCEPTED")

    async def close_work(conn, *, command_id):
        calls.append("close_work")
        return 1

    async def cancel_creates(conn, *, command_id):
        calls.append("cancel_creates")
        return 1

    async def cancel_outbox(conn, *, command_id):
        calls.append("cancel_outbox")
        return 1

    async def update(conn, **kwargs):
        row = _command_row(phase=kwargs["phase"])
        row["effect"] = kwargs.get("effect")
        row["owner_phase"] = kwargs.get("owner_phase")
        row["result_ref"] = kwargs.get("result_ref")
        return row

    monkeypatch.setattr(repo, "accept_command_in_tx", accept)
    monkeypatch.setattr(repo, "request_tenant_work_close_in_tx", close_work)
    monkeypatch.setattr(repo, "cancel_unstarted_kb_creates_in_tx", cancel_creates)
    monkeypatch.setattr(repo, "cancel_undispatched_outbox_in_tx", cancel_outbox)
    monkeypatch.setattr(repo, "update_command_result_in_tx", update)

    service = TenantLifecycleService(pool=_Pool())
    result = await service.fence_command(_command_pb())
    assert result.phase == lp_pb.COMPONENT_PHASE_SUCCEEDED
    assert result.effect == lp_pb.COMPONENT_EFFECT_FENCED
    assert calls == ["close_work", "cancel_creates", "cancel_outbox"]


@pytest.mark.asyncio
async def test_drain_command_returns_drained_when_no_work(monkeypatch):
    async def accept(conn, *, command, action):
        return _command_row(phase="ACCEPTED")

    async def list_work(conn, *, tenant_id):
        return []

    async def get_command(conn, *, tenant_id, command_id):
        return _command_row(phase="ACCEPTED")

    async def get_fence(conn, *, tenant_id, scope_key=None):
        return {
            "state": "CLOSING",
            "fenced_at": datetime.now(timezone.utc),
            "disposition": "RETAIN",
            "retention_ref": "policy/ref",
            "retention_until": None,
        }

    async def drain_status(conn, *, tenant_id, command_id):
        return {
            "works": [],
            "uploads": [],
            "unsent_outbox_count": 0,
            "command_phase": "ACCEPTED",
            "command_effect": None,
        }

    async def update(conn, **kwargs):
        row = _command_row(phase=kwargs["phase"])
        row["effect"] = kwargs.get("effect")
        row["owner_phase"] = kwargs.get("owner_phase")
        row["result_ref"] = kwargs.get("result_ref")
        return row

    monkeypatch.setattr(repo, "accept_command_in_tx", accept)
    monkeypatch.setattr(repo, "list_tenant_work", list_work)
    monkeypatch.setattr(repo, "get_command", get_command)
    monkeypatch.setattr(repo, "get_tenant_fence", get_fence)
    monkeypatch.setattr(repo, "get_drain_status", drain_status)
    monkeypatch.setattr(repo, "update_command_result_in_tx", update)

    service = TenantLifecycleService(pool=_Pool())
    result = await service.drain_command(
        _command_pb(disposition=lp_pb.DATA_DISPOSITION_RETAIN)
    )
    assert result.phase == lp_pb.COMPONENT_PHASE_SUCCEEDED
    assert result.effect == lp_pb.COMPONENT_EFFECT_DRAINED


@pytest.mark.asyncio
async def test_drain_command_blocks_while_unresolved_work_exists(monkeypatch):
    async def accept(conn, *, command, action):
        return _command_row(phase="ACCEPTED")

    async def list_work(conn, *, tenant_id):
        return []

    async def get_command(conn, *, tenant_id, command_id):
        return _command_row(phase="ACCEPTED")

    async def get_fence(conn, *, tenant_id, scope_key=None):
        return {
            "state": "CLOSING",
            "fenced_at": datetime.now(timezone.utc),
            "disposition": "RETAIN",
            "retention_ref": "policy/ref",
            "retention_until": None,
        }

    async def drain_status(conn, *, tenant_id, command_id):
        return {
            "works": [
                {
                    "work_id": "w1",
                    "kind": "KB_CREATE",
                    "state": "UNKNOWN",
                    "create_outcome": "UNKNOWN",
                }
            ],
            "uploads": [],
            "unsent_outbox_count": 0,
            "command_phase": "ACCEPTED",
            "command_effect": None,
        }

    async def update(conn, **kwargs):
        row = _command_row(phase=kwargs["phase"])
        row["effect"] = kwargs.get("effect")
        row["reason_code"] = kwargs.get("reason_code") or ""
        row["owner_phase"] = kwargs.get("owner_phase")
        return row

    monkeypatch.setattr(repo, "accept_command_in_tx", accept)
    monkeypatch.setattr(repo, "list_tenant_work", list_work)
    monkeypatch.setattr(repo, "get_command", get_command)
    monkeypatch.setattr(repo, "get_tenant_fence", get_fence)
    monkeypatch.setattr(repo, "get_drain_status", drain_status)
    monkeypatch.setattr(repo, "update_command_result_in_tx", update)

    service = TenantLifecycleService(pool=_Pool())
    result = await service.drain_command(
        _command_pb(disposition=lp_pb.DATA_DISPOSITION_RETAIN)
    )
    assert result.phase == lp_pb.COMPONENT_PHASE_BLOCKED
    assert result.reason_code == repo.KB_CREATE_RESULT_UNKNOWN


@pytest.mark.asyncio
async def test_dispose_requires_drain_and_does_not_claim_retired(monkeypatch):
    async def accept(conn, *, command, action):
        return _command_row(phase="ACCEPTED")

    async def get_command(conn, *, tenant_id, command_id):
        row = _command_row(phase="ACCEPTED")
        row["action"] = "DISPOSE"
        return row

    async def get_fence(conn, *, tenant_id, scope_key=None):
        return {
            "state": "CLOSING",
            "close_operation_id": OPERATION_ID,
            "fenced_at": datetime.now(timezone.utc),
            "disposition": "PURGE",
            "retention_ref": "policy/ref",
            "retention_until": None,
        }

    async def has_drain(conn, *, tenant_id, scope_key, operation_id):
        return False

    async def update(conn, **kwargs):
        row = _command_row(phase=kwargs["phase"])
        row["effect"] = kwargs.get("effect")
        row["reason_code"] = kwargs.get("reason_code") or ""
        row["owner_phase"] = kwargs.get("owner_phase")
        return row

    monkeypatch.setattr(repo, "accept_command_in_tx", accept)
    monkeypatch.setattr(repo, "get_command", get_command)
    monkeypatch.setattr(repo, "get_tenant_fence", get_fence)
    monkeypatch.setattr(repo, "has_succeeded_drain", has_drain)
    monkeypatch.setattr(repo, "update_command_result_in_tx", update)

    service = TenantLifecycleService(pool=_Pool())
    result = await service.dispose_command(_command_pb())
    assert result.phase == lp_pb.COMPONENT_PHASE_BLOCKED
    assert result.reason_code == repo.DEPENDENCIES_NOT_DRAINED
    assert result.effect != lp_pb.COMPONENT_EFFECT_RETIRED


@pytest.mark.asyncio
async def test_get_command_does_not_cross_tenant(monkeypatch):
    async def get_command(conn, *, tenant_id, command_id):
        return None

    monkeypatch.setattr(repo, "get_command", get_command)
    service = TenantLifecycleService(pool=_Pool())
    with pytest.raises(LookupError):
        await service.get_command(
            resource_tenant_id=OTHER_TENANT, command_id=COMMAND_ID
        )


# ── grpc_server acceptance gate ─────────────────────────────────────────────


def _closing_fence(monkeypatch):
    async def lock(conn, *, tenant_id, scope_key=None):
        return {"state": "CLOSING", "tenant_id": tenant_id}

    monkeypatch.setattr(repo, "lock_tenant_fence", lock)


@pytest.mark.asyncio
async def test_create_kb_rejected_after_fence(monkeypatch):
    _closing_fence(monkeypatch)
    servicer = KBServiceServicer(pool=_Pool(_GateConn()))
    request = kb_pb.CreateKBRequest(
        tenant_id=TENANT_ID, name="kb", embedding_model="bge-m3"
    )
    with pytest.raises(RuntimeError, match="TENANT_CLOSING"):
        await servicer._create_kb(request, _Ctx())


@pytest.mark.asyncio
async def test_upload_url_rejected_after_fence(monkeypatch):
    _closing_fence(monkeypatch)
    servicer = KBServiceServicer(
        pool=_Pool(_GateConn()), object_store=_FakeObjectStore()
    )
    request = kb_pb.GetDocumentUploadURLRequest(
        tenant_id=TENANT_ID,
        kb_id=KB_ID,
        file_name="a.pdf",
        file_type="pdf",
        file_size_bytes=1,
        idempotency_key=str(uuid.uuid4()),
    )
    with pytest.raises(RuntimeError, match="TENANT_CLOSING"):
        await servicer._get_document_upload_url(request, _Ctx())


@pytest.mark.asyncio
async def test_query_rejected_after_fence(monkeypatch):
    _closing_fence(monkeypatch)
    servicer = KBServiceServicer(pool=_Pool(_GateConn()))
    request = kb_pb.QueryRequest(
        tenant_id=TENANT_ID,
        kb_id=KB_ID,
        question="hi",
        idempotency_key=str(uuid.uuid4()),
    )
    with pytest.raises(RuntimeError, match="TENANT_CLOSING"):
        await servicer._query(request, _Ctx())


@pytest.mark.asyncio
async def test_delete_kb_rejected_after_fence(monkeypatch):
    _closing_fence(monkeypatch)
    servicer = KBServiceServicer(pool=_Pool(_GateConn()))
    request = kb_pb.DeleteKBRequest(tenant_id=TENANT_ID, kb_id=KB_ID)
    with pytest.raises(RuntimeError, match="TENANT_CLOSING"):
        await servicer._delete_kb(request, _Ctx())


@pytest.mark.asyncio
async def test_upload_url_reserves_issue_before_presign(monkeypatch):
    events: list[str] = []

    async def lock(conn, *, tenant_id, scope_key=None):
        return {"state": "OPEN", "tenant_id": tenant_id}

    async def reserve(conn, **kwargs):
        events.append("reserve")
        return {"issue_id": str(uuid.uuid4())}

    async def mark(conn, **kwargs):
        events.append("mark")
        return {"issue_id": kwargs["issue_id"], "state": kwargs["state"]}

    class _Store:
        presign_ttl_seconds = 900

        async def presigned_put_object(self, *, key):
            events.append("presign")
            return f"https://rustfs.example/{key}"

    monkeypatch.setattr(repo, "lock_tenant_fence", lock)
    monkeypatch.setattr(repo, "reserve_upload_issue_in_tx", reserve)
    monkeypatch.setattr(repo, "mark_upload_issue_in_tx", mark)
    servicer = KBServiceServicer(
        pool=_Pool(_GateConn()), object_store=_Store()
    )
    request = kb_pb.GetDocumentUploadURLRequest(
        tenant_id=TENANT_ID,
        kb_id=KB_ID,
        file_name="a.pdf",
        file_type="pdf",
        file_size_bytes=1,
        idempotency_key=str(uuid.uuid4()),
    )
    response = await servicer._get_document_upload_url(request, _Ctx())
    assert response.upload_url.startswith("https://rustfs.example/")
    assert events == ["reserve", "presign", "mark"]


@pytest.mark.asyncio
async def test_complete_upload_rejected_after_fence(monkeypatch):
    _closing_fence(monkeypatch)

    class _Store:
        presign_ttl_seconds = 900

        async def stat_object(self, *, key):
            return {"size": 10}

    servicer = KBServiceServicer(
        pool=_Pool(_GateConn()), object_store=_Store()
    )
    request = kb_pb.CompleteDocumentUploadRequest(
        tenant_id=TENANT_ID,
        kb_id=KB_ID,
        doc_id=DOC_ID,
        file_name="a.pdf",
        file_type="pdf",
        idempotency_key=str(uuid.uuid4()),
    )
    with pytest.raises(RuntimeError, match="TENANT_CLOSING"):
        await servicer._complete_document_upload(request, _Ctx())


@pytest.mark.asyncio
async def test_rebuild_trigger_rejected_after_fence(monkeypatch):
    _closing_fence(monkeypatch)
    servicer = KBServiceServicer(pool=_Pool(_GateConn()))
    with pytest.raises(repo.TenantClosingError):
        await servicer._trigger_rebuild_in_tx(
            _GateConn(),
            _Ctx(),
            tenant_id=TENANT_ID,
            kb_id=KB_ID,
            kb_row=KB_ROW,
            idem_key=str(uuid.uuid4()),
            actor=None,
        )


@pytest.mark.asyncio
async def test_update_permissions_rejected_after_fence(monkeypatch):
    _closing_fence(monkeypatch)
    servicer = KBServiceServicer(pool=_Pool(_GateConn()))
    request = kb_pb.UpdateKBPermissionsRequest(
        tenant_id=TENANT_ID,
        kb_id=KB_ID,
        idempotency_key=str(uuid.uuid4()),
        public_read=True,
    )
    with pytest.raises(RuntimeError, match="TENANT_CLOSING"):
        await servicer._update_kb_permissions(request, _Ctx())


# ── dispatcher / consumer closure ───────────────────────────────────────────


class _DispatcherConn:
    def __init__(self, event):
        self.event = event

    def transaction(self):
        @asynccontextmanager
        async def _tx():
            yield self

        return _tx()

    async def fetch(self, sql, *args):
        if "FROM kb_tenant_fences" in sql:
            return [
                {
                    "tenant_id": self.event["tenant_id"],
                    "state": "CLOSING",
                }
            ]
        if "kb_outbox_events" in sql and "published = FALSE" in sql:
            return [dict(self.event)]
        return []

    async def fetchval(self, sql, *args):
        return 0

    async def execute(self, sql, *args):
        return "UPDATE 1"


class _NATS:
    def __init__(self):
        self.published = []

    async def publish(self, subject, payload):
        self.published.append((subject, payload))


@pytest.mark.asyncio
async def test_dispatcher_does_not_publish_closing_tenant(monkeypatch):
    event = {
        "id": 1,
        "tenant_id": uuid.UUID(TENANT_ID),
        "event_type": "kb.parse",
        "payload": json.dumps({"task_id": str(uuid.uuid4())}),
        "published": False,
        "created_at": None,
    }
    cancelled: list[list[dict]] = []

    async def cancel(conn, *, events):
        cancelled.append(list(events))
        return len(events)

    monkeypatch.setattr(repo, "cancel_outbox_events_for_closure_in_tx", cancel)
    pool = _Pool(_DispatcherConn(event))
    nats = _NATS()
    dispatcher = OutboxDispatcher(
        pool=pool, nats_client=nats, subject="ani.tasks.kb.parse.v2"
    )
    dispatched = await dispatcher._dispatch_once()
    assert dispatched == 0
    assert nats.published == []
    assert len(cancelled) == 1
    assert cancelled[0][0]["id"] == 1


class _FakeOrchestrator:
    def __init__(self):
        self.calls = []

    async def process_document(self, **kwargs):
        self.calls.append(kwargs)


@pytest.mark.asyncio
async def test_parse_consumer_rejects_closing_and_closes_task(monkeypatch):
    closed: list[str] = []

    async def claim(conn, **kwargs):
        return {"_outcome": "closing"}

    async def close_op(conn, *, tenant_id, operation_id):
        closed.append(operation_id)
        return True

    monkeypatch.setattr(repo, "claim_tenant_work_in_tx", claim)
    monkeypatch.setattr(repo, "close_operation_for_tenant_closing_in_tx", close_op)
    orchestrator = _FakeOrchestrator()
    consumer = ParseConsumer(
        nats_client=None,
        db_pool=_Pool(),
        orchestrator=orchestrator,
        subject="ani.tasks.kb.parse.v2",
    )
    task_id = str(uuid.uuid4())
    await consumer.process_message(
        {
            "tenant_id": TENANT_ID,
            "kb_id": KB_ID,
            "doc_id": DOC_ID,
            "storage_path": f"{KB_ID}/{DOC_ID}",
            "file_name": "a.pdf",
            "task_id": task_id,
        }
    )
    assert orchestrator.calls == []
    assert closed == [task_id]


@pytest.mark.asyncio
async def test_rebuild_consumer_rejects_closing_and_closes_task(monkeypatch):
    closed: list[str] = []

    async def claim(conn, **kwargs):
        return {"_outcome": "closing"}

    async def close_op(conn, *, tenant_id, operation_id):
        closed.append(operation_id)
        return True

    monkeypatch.setattr(repo, "claim_tenant_work_in_tx", claim)
    monkeypatch.setattr(repo, "close_operation_for_tenant_closing_in_tx", close_op)
    orchestrator = _FakeOrchestrator()
    consumer = RebuildConsumer(
        nats_client=None,
        db_pool=_Pool(),
        orchestrator=orchestrator,
        subject="ani.tasks.kb.rebuild.v1",
    )
    task_id = str(uuid.uuid4())
    await consumer.process_message(
        {"tenant_id": TENANT_ID, "kb_id": KB_ID, "task_id": task_id}
    )
    assert orchestrator.calls == []
    assert closed == [task_id]
