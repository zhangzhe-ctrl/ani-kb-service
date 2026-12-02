"""Shared pytest compatibility stubs.

S3-KB-CONTROL added a tenant fence and work-journal to every real KB
acceptance path. The pre-existing unit tests in this repository use minimal
fake asyncpg connections that only understand the old SQL; they are not
testing the lifecycle gate. This autouse fixture provides an OPEN fence and a
benign work journal for those legacy tests so their original subject
(vector/object wiring, idempotency, audit, etc.) remains verified.

The lifecycle test module (`test_tenant_lifecycle.py`) opts out and exercises
the real gate/repository behavior against dedicated fakes.
"""
from __future__ import annotations

import os
import sys
import uuid
from pathlib import Path
from typing import Any

import pytest

_SERVICE_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, _SERVICE_ROOT)
sys.path.insert(0, os.path.join(_SERVICE_ROOT, "app", "generated"))


@pytest.fixture(autouse=True)
def _legacy_tenant_gate_stub(monkeypatch, request):
    if Path(str(request.node.fspath)).name.startswith("test_tenant_lifecycle"):
        yield
        return

    from app.repositories import tenant_lifecycle as repo

    registry: dict[str, dict[str, Any]] = {}

    def _open_fence(tenant_id: str, scope_key: str | None = None) -> dict[str, Any]:
        return {
            "tenant_id": tenant_id,
            "scope_key": scope_key or "kb",
            "state": "OPEN",
            "close_operation_id": None,
            "disposition": None,
            "retention_ref": None,
            "retention_until": None,
            "fenced_at": None,
        }

    async def lock_tenant_fence(conn, *, tenant_id, scope_key=None):
        return _open_fence(tenant_id, scope_key)

    async def get_tenant_fence(conn, *, tenant_id, scope_key=None):
        return _open_fence(tenant_id, scope_key)

    async def get_tenant_fence_any_scope(conn, *, tenant_id):
        return _open_fence(tenant_id)

    async def get_fence_states(conn, *, tenant_ids, scope_key=None):
        return {}

    async def claim_tenant_work_in_tx(
        conn, *, tenant_id, work_kind, original_id, owner_id, epoch
    ):
        work_id = str(uuid.uuid4())
        work = {
            "work_id": work_id,
            "tenant_id": tenant_id,
            "kind": work_kind,
            "original_id": original_id,
            "owner_id": owner_id,
            "epoch": epoch,
            "state": "RUNNING",
            "create_stage": None,
            "create_outcome": None,
            "_outcome": "claimed",
        }
        registry[work_id] = work
        return work

    async def finish_tenant_work_in_tx(conn, *, work_id, owner_id, epoch, result=None):
        return {
            "work_id": work_id,
            "owner_id": owner_id,
            "epoch": epoch,
            "state": "DONE",
            "result": result or {},
        }

    async def reserve_upload_issue_in_tx(
        conn, *, tenant_id, kb_id, doc_id, key, expires_at
    ):
        return {"issue_id": str(uuid.uuid4())}

    async def mark_upload_issue_in_tx(conn, *, issue_id, state, expires_at=None):
        return {"issue_id": issue_id, "state": state}

    async def request_tenant_work_close_in_tx(conn, *, command_id):
        return 0

    async def cancel_unstarted_kb_creates_in_tx(conn, *, command_id):
        return 0

    async def cancel_undispatched_outbox_in_tx(conn, *, command_id):
        return 0

    async def cancel_outbox_events_for_closure_in_tx(conn, *, events):
        return 0

    async def close_operation_for_tenant_closing_in_tx(
        conn, *, tenant_id, operation_id
    ):
        return True

    async def mark_outbox_cancelled_batch(conn, *, event_ids):
        return len(event_ids)

    async def get_tenant_work(conn, *, work_id):
        return registry.get(work_id)

    async def reserve_kb_create_in_tx(
        conn,
        *,
        tenant_id,
        kb_id,
        original_operation_id,
        idempotency_key,
        backend_ref,
        collection_name,
        request_fingerprint,
    ):
        work_id = str(uuid.uuid4())
        work = {
            "work_id": work_id,
            "tenant_id": tenant_id,
            "kind": "KB_CREATE",
            "original_id": str(kb_id),
            "owner_id": None,
            "epoch": 0,
            "state": "ACCEPTED",
            "kb_id": kb_id,
            "original_operation_id": original_operation_id,
            "idempotency_key": idempotency_key,
            "vector_backend_ref": backend_ref,
            "collection_name": collection_name,
            "create_stage": "KB_RECORDED",
            "create_outcome": "NOT_ATTEMPTED",
            "create_attempt_count": 0,
        }
        registry[work_id] = work
        return work

    async def get_kb_create_work_by_kb_id(conn, *, tenant_id, kb_id):
        for work in registry.values():
            if (
                work.get("kind") == "KB_CREATE"
                and str(work.get("original_id")) == str(kb_id)
            ):
                return work
        return None

    async def begin_kb_dimension_probe_in_tx(conn, *, work_id, owner_id, epoch):
        work = registry.get(work_id)
        if work is None:
            return None
        work.update(
            {
                "owner_id": owner_id,
                "epoch": epoch,
                "create_stage": "DIMENSION_PROBE",
                "state": "RUNNING",
            }
        )
        return work

    async def begin_kb_collection_create_in_tx(
        conn, *, work_id, owner_id, epoch, dimension
    ):
        work = registry.get(work_id)
        if work is None:
            return {"_outcome": "stale"}
        work.update(
            {
                "owner_id": owner_id,
                "epoch": epoch,
                "create_stage": "CREATE_DISPATCHING",
                "create_attempt_count": int(
                    work.get("create_attempt_count") or 0
                ) + 1,
                "state": "RUNNING",
                "dimension": dimension,
                "_outcome": "claimed",
            }
        )
        return work

    async def record_kb_collection_result_in_tx(
        conn, *, work_id, owner_id, epoch, result
    ):
        work = registry.get(work_id)
        if work is None:
            return None
        outcome = str(result.get("outcome") or "")
        if outcome == "PRESENT":
            work.update(
                {
                    "create_stage": "COLLECTION_PRESENT",
                    "create_outcome": "PRESENT",
                    "state": "RUNNING",
                }
            )
        elif outcome == "UNKNOWN":
            work.update(
                {
                    "create_stage": "CREATE_UNKNOWN",
                    "create_outcome": "UNKNOWN",
                    "state": "UNKNOWN",
                }
            )
        return work

    async def mark_kb_create_metadata_recorded_in_tx(
        conn, *, work_id, owner_id, epoch
    ):
        work = registry.get(work_id)
        if work is None:
            return None
        work.update(
            {
                "create_stage": "METADATA_RECORDED",
                "create_outcome": "PRESENT",
                "state": "DONE",
            }
        )
        return work

    async def get_drain_status(conn, *, tenant_id, command_id):
        return {
            "works": [],
            "uploads": [],
            "unsent_outbox_count": 0,
            "command_phase": None,
            "command_effect": None,
        }

    async def list_active_drain_commands(conn, *, limit=100):
        return []

    async def has_succeeded_drain(
        conn, *, tenant_id, scope_key, operation_id
    ):
        return True

    for name, replacement in {
        "lock_tenant_fence": lock_tenant_fence,
        "get_tenant_fence": get_tenant_fence,
        "get_tenant_fence_any_scope": get_tenant_fence_any_scope,
        "get_fence_states": get_fence_states,
        "claim_tenant_work_in_tx": claim_tenant_work_in_tx,
        "finish_tenant_work_in_tx": finish_tenant_work_in_tx,
        "reserve_upload_issue_in_tx": reserve_upload_issue_in_tx,
        "mark_upload_issue_in_tx": mark_upload_issue_in_tx,
        "request_tenant_work_close_in_tx": request_tenant_work_close_in_tx,
        "cancel_unstarted_kb_creates_in_tx": cancel_unstarted_kb_creates_in_tx,
        "cancel_undispatched_outbox_in_tx": cancel_undispatched_outbox_in_tx,
        "cancel_outbox_events_for_closure_in_tx": cancel_outbox_events_for_closure_in_tx,
        "close_operation_for_tenant_closing_in_tx": close_operation_for_tenant_closing_in_tx,
        "mark_outbox_cancelled_batch": mark_outbox_cancelled_batch,
        "get_tenant_work": get_tenant_work,
        "reserve_kb_create_in_tx": reserve_kb_create_in_tx,
        "get_kb_create_work_by_kb_id": get_kb_create_work_by_kb_id,
        "begin_kb_dimension_probe_in_tx": begin_kb_dimension_probe_in_tx,
        "begin_kb_collection_create_in_tx": begin_kb_collection_create_in_tx,
        "record_kb_collection_result_in_tx": record_kb_collection_result_in_tx,
        "mark_kb_create_metadata_recorded_in_tx": mark_kb_create_metadata_recorded_in_tx,
        "get_drain_status": get_drain_status,
        "list_active_drain_commands": list_active_drain_commands,
        "has_succeeded_drain": has_succeeded_drain,
    }.items():
        monkeypatch.setattr(repo, name, replacement)

    yield
