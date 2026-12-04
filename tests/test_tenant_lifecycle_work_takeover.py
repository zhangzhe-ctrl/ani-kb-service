"""S3-KB-CONTROL regression: closing-period redelivery must close work.

Reproduces the P1 review path end to end against the real lifecycle
repository functions, with an in-memory asyncpg-shaped connection:

  claim succeeds -> the original consumer exits -> Fence moves the work to
  CLOSING -> JetStream redelivers -> the consumer persists task + work as
  terminal (TENANT_CLOSING) -> Drain sees no work and succeeds.

The module name starts with ``test_tenant_lifecycle`` so the legacy gate
stub in tests/conftest.py does not replace the repository functions under
test. No real PostgreSQL/Milvus/RustFS is required.
"""
from __future__ import annotations

import asyncio
import json
import os
import sys
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

_SERVICE_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, _SERVICE_ROOT)
sys.path.insert(0, os.path.join(_SERVICE_ROOT, "app", "generated"))

from app.consumers.parse_consumer import ParseConsumer
from app.consumers.rebuild_consumer import RebuildConsumer
from app.core.config import settings
from app.repositories import tenant_lifecycle as repo
from app.services.tenant_lifecycle import TenantLifecycleService

TENANT_ID = "11111111-1111-1111-1111-111111111111"
KB_ID = "22222222-2222-2222-2222-222222222222"
DOC_ID = "33333333-3333-3333-3333-333333333333"
TASK_ID = "55555555-5555-5555-5555-555555555555"
COMMAND_ID = "44444444-4444-4444-4444-444444444444"
CLOSE_OPERATION_ID = "77777777-7777-7777-7777-777777777777"


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _work_row(
    *,
    kind: str,
    original_id: str,
    owner_id: str = "old-owner",
    epoch: int = 1,
    state: str = "RUNNING",
) -> dict:
    return {
        "work_id": uuid.uuid4(),
        "tenant_id": uuid.UUID(TENANT_ID),
        "kind": kind,
        "original_id": original_id,
        "owner_id": owner_id,
        "epoch": epoch,
        "state": state,
        "close_command_id": uuid.UUID(COMMAND_ID) if state == "CLOSING" else None,
        "lease_until": None,
        "result": {},
        "kb_id": None,
        "original_operation_id": None,
        "idempotency_key": None,
        "request_fingerprint": None,
        "vector_backend_ref": None,
        "collection_name": None,
        "create_stage": None,
        "dimension": None,
        "create_attempt_count": 0,
        "create_outcome": None,
        "observed_at": None,
        "updated_at": _now(),
    }


class _StateConn:
    """In-memory stand-in for the small SQL surface used by the P1 flow.

    Implements fence lock/read, work insert/select/takeover/finish,
    kb_operations close, command read/update, and the drain status reads.
    Statement dispatch is by substring, matching the real repository SQL.
    """

    def __init__(self):
        self.fence: dict | None = None
        self.works: dict[str, dict] = {}
        self.operations: dict[str, dict] = {}
        self.knowledge_bases: dict[str, dict] = {}
        self.commands: dict[str, dict] = {}
        self.uploads: list[dict] = []
        self.outbox_pending = 0

    def transaction(self):
        @asynccontextmanager
        async def _tx():
            yield self

        return _tx()

    @staticmethod
    def _sql(sql: str) -> str:
        return " ".join(sql.split())

    async def execute(self, sql, *args):
        s = self._sql(sql)
        if "INSERT INTO kb_tenant_fences" in s:
            if self.fence is None:
                self.fence = {
                    "tenant_id": args[0],
                    "scope_key": args[1],
                    "state": "OPEN",
                    "close_operation_id": None,
                    "disposition": None,
                    "retention_ref": None,
                    "retention_until": None,
                    "fenced_at": None,
                    "updated_at": _now(),
                }
            return "INSERT 0 1"
        if "UPDATE kb_tenant_work" in s and "close_command_id" in s:
            command = self.commands.get(str(args[0]))
            if command is None:
                return "UPDATE 0"
            count = 0
            for work in self.works.values():
                if (
                    work["tenant_id"] == command["tenant_id"]
                    and work["state"] in ("ACCEPTED", "RUNNING")
                    and work["close_command_id"] in (None, command["command_id"])
                ):
                    work["state"] = "CLOSING"
                    work["close_command_id"] = command["command_id"]
                    work["updated_at"] = _now()
                    count += 1
            return f"UPDATE {count}"
        if "UPDATE kb_operations" in s:
            operation = self.operations.get(str(args[0]))
            if operation is None or operation["status"] in ("completed", "failed"):
                return "UPDATE 0"
            if "SET status = 'running'" in s:
                operation["status"] = "running"
            elif "SET status = $2" in s:
                operation["status"] = args[1]
                operation["result"] = json.loads(args[2]) if args[2] else None
            else:
                operation["status"] = "failed"
                operation["result"] = {
                    "reason_code": "TENANT_CLOSING",
                    "error": "TENANT_CLOSING",
                }
            return "UPDATE 1"
        return "UPDATE 0"

    async def fetchrow(self, sql, *args):
        s = self._sql(sql)
        if "FROM kb_tenant_fences" in s:
            return dict(self.fence) if self.fence else None
        if "FROM knowledge_bases" in s:
            return self.knowledge_bases.get(str(args[0]))
        if "INSERT INTO kb_tenant_work" in s:
            tenant_id, kind, original_id, owner_id, epoch, _lease = args
            if self._find_work(tenant_id, kind, original_id) is not None:
                return None
            work = _work_row(
                kind=kind,
                original_id=original_id,
                owner_id=owner_id,
                epoch=int(epoch),
                state="RUNNING",
            )
            work["lease_until"] = _now()
            self.works[str(work["work_id"])] = work
            return dict(work)
        if (
            "FROM kb_tenant_work" in s
            and "kind = $2" in s
            and "original_id = $3" in s
        ):
            work = self._find_work(args[0], args[1], args[2])
            return dict(work) if work else None
        if "UPDATE kb_tenant_work" in s and "SET state = 'DONE'" in s:
            work = self.works.get(str(args[0]))
            if work is None:
                return None
            if work["owner_id"] != args[1] or int(work["epoch"]) != int(args[2]):
                return None
            if work["state"] not in ("ACCEPTED", "RUNNING", "CLOSING", "DONE"):
                return None
            work["state"] = "DONE"
            work["result"] = json.loads(args[3])
            work["lease_until"] = None
            work["updated_at"] = _now()
            return dict(work)
        if "UPDATE kb_tenant_work" in s and "SET owner_id = $2" in s:
            work = self.works.get(str(args[0]))
            if work is None:
                return None
            work["owner_id"] = args[1]
            work["epoch"] = int(args[2])
            work["state"] = "CLOSING"
            work["lease_until"] = None
            work["updated_at"] = _now()
            return dict(work)
        if "SELECT tenant_id FROM kb_tenant_commands WHERE command_id = $1" in s:
            command = self.commands.get(str(args[0]))
            return {"tenant_id": command["tenant_id"]} if command else None
        if "FROM kb_tenant_commands" in s and "command_id = $1" in s:
            command = self.commands.get(str(args[0]))
            if command is None or command["tenant_id"] != args[1]:
                return None
            return dict(command)
        if "UPDATE kb_tenant_commands" in s and "RETURNING" in s:
            command = self.commands.get(str(args[0]))
            if command is None:
                return None
            (
                _command_id,
                phase,
                effect,
                owner_phase,
                reason_code,
                reason_message,
                retryable,
                result_ref,
            ) = args
            command.update(
                {
                    "phase": phase,
                    "effect": effect,
                    "owner_phase": owner_phase,
                    "reason_code": reason_code,
                    "reason_message": reason_message,
                    "retryable": retryable,
                    "result_ref": result_ref,
                    "observed_at": _now(),
                    "updated_at": _now(),
                }
            )
            return dict(command)
        return None

    async def fetch(self, sql, *args):
        s = self._sql(sql)
        if "FROM kb_tenant_work" in s and "state IN" in s:
            return [
                dict(work)
                for work in self.works.values()
                if work["tenant_id"] == args[0]
                and work["state"] in ("ACCEPTED", "RUNNING", "CLOSING", "UNKNOWN")
            ]
        if "FROM kb_upload_issues" in s:
            return list(self.uploads)
        return []

    async def fetchval(self, sql, *args):
        return self.outbox_pending

    def _find_work(self, tenant_id, kind, original_id) -> dict | None:
        for work in self.works.values():
            if (
                work["tenant_id"] == tenant_id
                and work["kind"] == kind
                and work["original_id"] == original_id
            ):
                return work
        return None


class _Pool:
    def __init__(self, conn: _StateConn):
        self._conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


class _Msg:
    """JetStream message fake; records the handler's ack."""

    metadata = None

    def __init__(self, payload: dict):
        self.data = json.dumps(payload).encode("utf-8")
        self.events: list[str] = []

    async def ack(self):
        self.events.append("ack")

    async def in_progress(self):
        self.events.append("in_progress")


class _FakeOrchestrator:
    def __init__(self):
        self.calls: list[dict] = []

    async def process_document(self, **kwargs):
        self.calls.append(kwargs)


def _conn_with_drain_command() -> _StateConn:
    conn = _StateConn()
    conn.commands[COMMAND_ID] = {
        "command_id": uuid.UUID(COMMAND_ID),
        "tenant_id": uuid.UUID(TENANT_ID),
        "scope": settings.kb_tenant_scope_key,
        "operation_id": uuid.UUID(CLOSE_OPERATION_ID),
        "action": "DRAIN",
        "input_fingerprint": b"x",
        "request_payload": {},
        "phase": "ACCEPTED",
        "owner_phase": None,
        "effect": None,
        "reason_code": "",
        "reason_message": "",
        "retryable": True,
        "result_ref": None,
        "cursor": None,
        "observed_at": _now(),
        "updated_at": _now(),
    }
    return conn


async def _fence(conn: _StateConn, *, expected_moved: int = 1) -> None:
    conn.fence["state"] = "CLOSING"
    conn.fence["close_operation_id"] = uuid.UUID(CLOSE_OPERATION_ID)
    conn.fence["disposition"] = "PURGE"
    conn.fence["fenced_at"] = _now()
    moved = await repo.request_tenant_work_close_in_tx(
        conn, command_id=COMMAND_ID
    )
    assert moved == expected_moved


async def _assert_drain_succeeds(conn: _StateConn) -> None:
    service = TenantLifecycleService(pool=_Pool(conn))
    result = await service._evaluate_drain_in_tx(
        conn, tenant_id=TENANT_ID, command_id=COMMAND_ID
    )
    assert result["phase"] == "SUCCEEDED"
    assert result["effect"] == "DRAINED"


# ── claim outcome matrix under a closed fence ───────────────────────────────


@pytest.mark.asyncio
async def test_claim_while_closing_keeps_new_work_rejected():
    conn = _StateConn()
    conn.fence = {
        "tenant_id": uuid.UUID(TENANT_ID),
        "scope_key": settings.kb_tenant_scope_key,
        "state": "CLOSING",
        "close_operation_id": uuid.UUID(CLOSE_OPERATION_ID),
        "disposition": "PURGE",
        "retention_ref": None,
        "retention_until": None,
        "fenced_at": _now(),
        "updated_at": _now(),
    }
    result = await repo.claim_tenant_work_in_tx(
        conn,
        tenant_id=TENANT_ID,
        work_kind="PARSE",
        original_id="never-accepted",
        owner_id="new-owner",
        epoch=1,
        allow_closing_takeover=True,
    )
    assert result["work_id"] is None
    assert result["_outcome"] == "closing"
    assert conn.works == {}

    # Callers without a closing close-out branch (QUERY at the RPC gate)
    # never receive a takeover even when an accepted work row exists.
    query_work = _work_row(kind="QUERY", original_id="query-1", state="CLOSING")
    conn.works[str(query_work["work_id"])] = query_work
    query = await repo.claim_tenant_work_in_tx(
        conn,
        tenant_id=TENANT_ID,
        work_kind="QUERY",
        original_id="query-1",
        owner_id="new-owner",
        epoch=1,
    )
    assert query["_outcome"] == "closing"


@pytest.mark.asyncio
async def test_claim_while_closing_reports_done_unknown_and_takeover():
    conn = _StateConn()
    conn.fence = {
        "tenant_id": uuid.UUID(TENANT_ID),
        "scope_key": settings.kb_tenant_scope_key,
        "state": "CLOSING",
        "close_operation_id": uuid.UUID(CLOSE_OPERATION_ID),
        "disposition": "PURGE",
        "retention_ref": None,
        "retention_until": None,
        "fenced_at": _now(),
        "updated_at": _now(),
    }
    done = _work_row(kind="PARSE", original_id="done-task", state="DONE")
    unknown = _work_row(kind="PARSE", original_id="unknown-task", state="UNKNOWN")
    closing = _work_row(
        kind="PARSE", original_id="closing-task", owner_id="old", epoch=3
    )
    for work in (done, unknown, closing):
        conn.works[str(work["work_id"])] = work

    async def claim(original_id: str) -> dict:
        return await repo.claim_tenant_work_in_tx(
            conn,
            tenant_id=TENANT_ID,
            work_kind="PARSE",
            original_id=original_id,
            owner_id="redelivery-owner",
            epoch=1,
            allow_closing_takeover=True,
        )

    assert (await claim("done-task"))["_outcome"] == "already_done"
    assert (await claim("unknown-task"))["_outcome"] == "unknown"

    taken = await claim("closing-task")
    assert taken["_outcome"] == "closing_takeover"
    assert taken["work_id"] == closing["work_id"]
    assert taken["state"] == "CLOSING"
    assert taken["owner_id"] == "redelivery-owner"
    assert int(taken["epoch"]) == 4


# ── PARSE: redelivery after Fence ───────────────────────────────────────────


@pytest.mark.asyncio
async def test_parse_redelivery_after_fence_closes_task_and_work():
    conn = _conn_with_drain_command()
    conn.operations[TASK_ID] = {"status": "running", "result": None}
    pool = _Pool(conn)
    orchestrator = _FakeOrchestrator()
    consumer = ParseConsumer(
        nats_client=None,
        db_pool=pool,
        orchestrator=orchestrator,
        subject="ani.tasks.kb.parse.v2",
    )
    payload = {
        "tenant_id": TENANT_ID,
        "kb_id": KB_ID,
        "doc_id": DOC_ID,
        "storage_path": f"{KB_ID}/{DOC_ID}",
        "file_name": "a.pdf",
        "task_id": TASK_ID,
    }

    # 1. The original delivery claims the work, then exits before finishing.
    claimed = await consumer._claim_parse_work(
        tenant_id=TENANT_ID, original_id=TASK_ID
    )
    assert claimed["_outcome"] == "claimed"
    work_id = str(claimed["work_id"])
    old_owner = claimed["owner_id"]
    old_epoch = int(claimed["epoch"])

    # 2. Fence moves the accepted work to CLOSING.
    await _fence(conn)
    assert conn.works[work_id]["state"] == "CLOSING"

    # 3. The redelivery must close the task and work, and the outer handler
    #    must ACK only after both terminal records are persisted.
    consumer._semaphore = asyncio.Semaphore(1)
    msg = _Msg(payload)
    await consumer._handle(msg)
    assert msg.events == ["ack"]
    assert orchestrator.calls == []

    work = conn.works[work_id]
    assert work["state"] == "DONE"
    assert work["result"]["reason_code"] == "TENANT_CLOSING"
    assert work["owner_id"] == consumer._work_owner
    assert int(work["epoch"]) == old_epoch + 1
    assert conn.operations[TASK_ID]["status"] == "failed"
    assert conn.operations[TASK_ID]["result"]["reason_code"] == "TENANT_CLOSING"

    # 4. The original owner's late finish is fenced by the epoch bump.
    stale = await repo.finish_tenant_work_in_tx(
        conn,
        work_id=work_id,
        owner_id=old_owner,
        epoch=old_epoch,
        result={"status": "completed"},
    )
    assert stale is None

    # 5. Drain no longer waits on the closed work.
    await _assert_drain_succeeds(conn)


# ── REBUILD: redelivery after Fence ─────────────────────────────────────────


@pytest.mark.asyncio
async def test_rebuild_redelivery_after_fence_closes_task_and_work():
    conn = _conn_with_drain_command()
    conn.operations[TASK_ID] = {"status": "running", "result": None}
    pool = _Pool(conn)
    orchestrator = _FakeOrchestrator()
    consumer = RebuildConsumer(
        nats_client=None,
        db_pool=pool,
        orchestrator=orchestrator,
        subject="ani.tasks.kb.rebuild.v1",
    )
    payload = {"tenant_id": TENANT_ID, "kb_id": KB_ID, "task_id": TASK_ID}

    claimed = await consumer._claim_rebuild_work(
        tenant_id=TENANT_ID, original_id=TASK_ID
    )
    assert claimed["_outcome"] == "claimed"
    work_id = str(claimed["work_id"])
    old_owner = claimed["owner_id"]
    old_epoch = int(claimed["epoch"])

    await _fence(conn)
    assert conn.works[work_id]["state"] == "CLOSING"

    consumer._semaphore = asyncio.Semaphore(1)
    msg = _Msg(payload)
    await consumer._handle(msg)
    assert msg.events == ["ack"]
    assert orchestrator.calls == []

    work = conn.works[work_id]
    assert work["state"] == "DONE"
    assert work["result"]["reason_code"] == "TENANT_CLOSING"
    assert work["owner_id"] == consumer._work_owner
    assert int(work["epoch"]) == old_epoch + 1
    assert conn.operations[TASK_ID]["status"] == "failed"
    assert conn.operations[TASK_ID]["result"]["reason_code"] == "TENANT_CLOSING"

    stale = await repo.finish_tenant_work_in_tx(
        conn,
        work_id=work_id,
        owner_id=old_owner,
        epoch=old_epoch,
        result={"status": "completed"},
    )
    assert stale is None

    await _assert_drain_succeeds(conn)


@pytest.mark.asyncio
async def test_rebuild_resolver_failure_finishes_work_before_ack():
    conn = _conn_with_drain_command()
    conn.operations[TASK_ID] = {"status": "pending", "result": None}
    service_id = "aaaaaaaa-0000-0000-0000-00000000e3d0"
    conn.knowledge_bases[KB_ID] = {
        "vector_store_id": "collection",
        "default_embedding_service_id": service_id,
        "default_chat_service_id": service_id,
    }

    def work_states():
        return [
            (work["kind"], work["original_id"], work["state"])
            for work in conn.works.values()
        ]

    resolving = []

    async def fail_resolution(*, tenant_id, inference_service_id):
        resolving.append((tenant_id, inference_service_id, work_states()))
        raise RuntimeError("no published inference service")

    ack_states = []

    class _RebuildMsg(_Msg):
        async def ack(self):
            ack_states.append((conn.operations[TASK_ID]["status"], work_states()))
            await super().ack()

    orchestrator = _FakeOrchestrator()
    consumer = RebuildConsumer(
        nats_client=None,
        db_pool=_Pool(conn),
        orchestrator=orchestrator,
        subject="ani.tasks.kb.rebuild.v1",
        inference_service_client=SimpleNamespace(resolve_endpoint=fail_resolution),
    )
    consumer._semaphore = asyncio.Semaphore(1)
    msg = _RebuildMsg({"tenant_id": TENANT_ID, "kb_id": KB_ID, "task_id": TASK_ID})

    await consumer._handle(msg)

    assert resolving == [(TENANT_ID, service_id, [("REBUILD", TASK_ID, "RUNNING")])]
    assert conn.operations[TASK_ID]["result"]["error"].endswith(
        "no published inference service"
    )
    assert ack_states == [("failed", [("REBUILD", TASK_ID, "DONE")])]
    assert msg.events == ["ack"]
    assert orchestrator.calls == []

    await _fence(conn, expected_moved=0)
    await _assert_drain_succeeds(conn)
