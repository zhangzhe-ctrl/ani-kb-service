"""S3-KB-DATA tests: real DisposeTenantKB disposal core and DeleteKB journal.

These tests use an in-memory disposal journal and hermetic Milvus/RustFS
fakes. No real PostgreSQL/Milvus/RustFS is required. The module name starts
with ``test_tenant_lifecycle`` so the legacy autouse gate stub in conftest.py
does not replace the lifecycle repository functions under test.
"""
from __future__ import annotations

import asyncio
import os
import sys
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import pytest

_SERVICE_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, _SERVICE_ROOT)
sys.path.insert(0, os.path.join(_SERVICE_ROOT, "app", "generated"))

from app.api.grpc_server import KBServiceServicer, _vector_store_name
from app.core.config import settings
from app.generated.kb.v1 import kb_service_pb2 as kb_pb
from app.object_store import ObjectStoreError
from app.repositories import audit as audit_repo
from app.repositories import kb_disposal as disposal_repo
from app.repositories import knowledge_base as kb_repo
from app.repositories import operation as operation_repo
from app.repositories import tenant_lifecycle as lifecycle_repo
from app.services.kb_disposal import KBDisposalService
from app.vector_store import VectorStoreError

TENANT_ID = "11111111-1111-1111-1111-111111111111"
KB_ID = "22222222-2222-2222-2222-222222222222"
NEW_KB_ID = "66666666-6666-6666-6666-666666666666"
COMMAND_ID = "44444444-4444-4444-4444-444444444444"
OPERATION_ID = "55555555-5555-5555-5555-555555555555"
SCOPE = "kb"
COLLECTION = _vector_store_name(KB_ID)


class _Pool:
    def __init__(self, conn=None):
        self._conn = conn or _Conn()

    @asynccontextmanager
    async def acquire(self):
        yield self._conn


class _Conn:
    def transaction(self):
        @asynccontextmanager
        async def _tx():
            yield self

        return _tx()

    async def execute(self, sql, *args):
        return "UPDATE 1"

    async def fetchrow(self, sql, *args):
        return None

    async def fetch(self, sql, *args):
        return []

    async def fetchval(self, sql, *args):
        return 0


class _Ctx:
    def invocation_metadata(self):
        return []

    def abort(self, code, message):
        raise RuntimeError(f"aborted: {code} {message}")


class _VectorStore:
    def __init__(self, *, present=False, fail_drop=0, events=None):
        self.present = present
        self.fail_drop = fail_drop
        self.has_calls: list[str] = []
        self.drops: list[str] = []
        self.events = events if events is not None else []

    async def has_collection(self, *, name):
        self.has_calls.append(name)
        return self.present

    async def drop_collection(self, *, name):
        self.drops.append(name)
        self.events.append(f"drop:{name}")
        if self.fail_drop:
            self.fail_drop -= 1
            raise VectorStoreError("milvus unavailable")
        self.present = False
        return True


class _ObjectStore:
    """In-memory versioned object store fake.

    ``versions`` is the authoritative inventory as dicts with
    ``key``/``kind``/``version_id``. Enumeration filters by the trusted
    ``object_prefix``; deletes match the exact (key, kind, version_id) and
    only remove that entry, so a shared bucket with another KB prefix stays
    untouched.
    """

    bucket = settings.rustfs_bucket

    def __init__(
        self,
        *,
        versions=None,
        names=None,
        versioning="Off",
        fail_remove=0,
        events=None,
        fail_keys=None,
        enumerate_fail_after=None,
        added_before_scan=None,
        cancel_after_delete=0,
        never_delete=False,
    ):
        self.versions = [dict(v) for v in (versions or [])]
        self.names = list(names or [])
        self.versioning = versioning
        self.fail_remove = fail_remove
        self.prefixes: list[str] = []
        self.removes: list[str] = []
        self.events = events if events is not None else []
        self.scopes: list[dict] = []
        self.delete_calls: list[dict] = []
        self._fail_keys = set(fail_keys or [])
        self.enumerate_fail_after = enumerate_fail_after
        self.cancel_after_delete = int(cancel_after_delete or 0)
        self.never_delete = never_delete
        self.scan_count = 0
        # {scan_number: [(key, kind, version_id)]} re-injected right before
        # that scan's first item (used to simulate a deleted version
        # reappearing during the final scan).
        self.added_before_scan = dict(added_before_scan or {})

    async def iter_owned_object_versions(self, scope):
        self.scopes.append(dict(scope))
        self.scan_count += 1
        for entry in self.added_before_scan.get(self.scan_count, []):
            if not any(
                v["key"] == entry[0]
                and v["kind"] == entry[1]
                and v["version_id"] == entry[2]
                for v in self.versions
            ):
                self.versions.append(
                    {"key": entry[0], "kind": entry[1], "version_id": entry[2]}
                )
        prefix = scope["object_prefix"]
        emitted = 0
        for entry in list(self.versions):
            if not entry["key"].startswith(prefix):
                continue
            if (
                self.enumerate_fail_after is not None
                and emitted >= self.enumerate_fail_after
            ):
                raise ObjectStoreError("object version pagination interrupted")
            yield (
                settings.rustfs_bucket,
                entry["key"],
                entry["kind"],
                entry["version_id"],
            )
            emitted += 1

    async def delete_owned_object_version(self, ref):
        self.delete_calls.append(dict(ref))
        self.events.append(
            f"delete:{ref['object_key']}:{ref['version_kind']}:"
            f"{ref['object_version_id']}"
        )
        if self.fail_remove:
            self.fail_remove -= 1
            raise ObjectStoreError("object version removal failed")
        if ref["object_key"] in self._fail_keys:
            raise ObjectStoreError("object version removal failed")
        if self.never_delete:
            # The API accepted the delete but the version is still visible on
            # the next complete rescan (eventual visibility / wrong backend).
            return True
        before = len(self.versions)
        self.versions = [
            v
            for v in self.versions
            if not (
                v["key"] == ref["object_key"]
                and v["kind"] == ref["version_kind"]
                and str(v["version_id"]) == str(ref["object_version_id"])
            )
        ]
        if self.cancel_after_delete:
            # The external delete was accepted but the worker died before it
            # could persist DELETE_ACKED.
            self.cancel_after_delete -= 1
            raise asyncio.CancelledError()
        return len(self.versions) != before

    async def bucket_versioning_state(self):
        return self.versioning

    async def list_object_names(self, *, prefix):
        return [n for n in self.names if n.startswith(prefix)]

    async def remove_objects_by_prefix(self, *, prefix):
        self.prefixes.append(prefix)
        self.removes.append(prefix)
        self.events.append(f"remove:{prefix}")
        if self.fail_remove:
            self.fail_remove -= 1
            # Simulate a partial delete: some objects may already be gone.
            self.names = [n for n in self.names if not n.startswith(prefix)]
            raise ObjectStoreError("object removal failed")
        removed = [n for n in self.names if n.startswith(prefix)]
        self.names = [n for n in self.names if not n.startswith(prefix)]
        return len(removed)


def _command(phase="ACCEPTED", retryable=True):
    return {
        "command_id": COMMAND_ID,
        "tenant_id": TENANT_ID,
        "scope": SCOPE,
        "operation_id": OPERATION_ID,
        "action": "DISPOSE",
        "input_fingerprint": b"x",
        "request_payload": {},
        "phase": phase,
        "owner_phase": None,
        "effect": None,
        "reason_code": "",
        "reason_message": "",
        "retryable": retryable,
        "result_ref": None,
        "cursor": None,
        "observed_at": datetime.now(timezone.utc),
        "updated_at": datetime.now(timezone.utc),
    }


def _kb_row(**overrides):
    row = {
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
        "ocr_enabled": False,
        "status": "active",
        "vector_store_id": COLLECTION,
        "doc_count": 0,
        "created_at": datetime.now(timezone.utc),
        "updated_at": datetime.now(timezone.utc),
    }
    row.update(overrides)
    return row


def _work(**overrides):
    work = {
        "work_id": str(uuid.uuid4()),
        "tenant_id": TENANT_ID,
        "kind": "KB_CREATE",
        "original_id": KB_ID,
        "owner_id": "owner-1",
        "epoch": 1,
        "state": "DONE",
        "kb_id": KB_ID,
        "collection_name": COLLECTION,
        "vector_backend_ref": disposal_repo.vector_backend_ref(),
        "create_stage": "METADATA_RECORDED",
        "create_outcome": "PRESENT",
        "create_attempt_count": 1,
    }
    work.update(overrides)
    return work


def _item(**overrides):
    item = {
        "tenant_id": TENANT_ID,
        "kb_id": KB_ID,
        "id": str(uuid.uuid4()),
        "command_id": None,
        "tenant_close_command_id": None,
        "vector_store_id": COLLECTION,
        "vector_backend_ref": disposal_repo.vector_backend_ref(),
        "vector_identity_source": "KB_ROW",
        "vector_original_work_id": None,
        "vector_create_outcome": "PRESENT",
        "vector_target_checked_at": datetime.now(timezone.utc),
        "object_prefix": f"{KB_ID}/",
        "storage_backend_ref": disposal_repo.object_backend_ref(),
        "disposition": "PURGE",
        "catalog_phase": "PENDING",
        "vector_phase": "PENDING",
        "object_phase": "PENDING",
        "object_scan_phase": "INVENTORY",
        "object_scan_generation": 0,
        "object_scan_complete_generation": 0,
        "object_scan_cursor": {},
        "object_verified_at": None,
        "source_snapshot": {},
        "last_error": None,
        "result_ref": None,
    }
    item.update(overrides)
    return item


def _state(**overrides):
    state = {
        "command": _command(),
        "fence": {
            "tenant_id": TENANT_ID,
            "scope_key": SCOPE,
            "state": "CLOSING",
            "close_operation_id": OPERATION_ID,
            "disposition": "PURGE",
            "retention_ref": "policy/ref",
            "retention_until": None,
            "fenced_at": datetime.now(timezone.utc),
        },
        "drain_ok": True,
        "drain_status": {
            "works": [],
            "uploads": [],
            "unsent_outbox_count": 0,
            "command_phase": "SUCCEEDED",
            "command_effect": "DRAINED",
        },
        "targets": [KB_ID],
        "kbs": {KB_ID: _kb_row()},
        "works": [],
        "issues": [],
        "docs": 0,
        "items": {},
        # (kb_id, backend, bucket, key, version_id) -> child row
        "versions": {},
        "upsert_batches": [],
        "pending_list_calls": [],
        "sessions": [],
        "events": [],
    }
    state.update(overrides)
    return state


def _version_key(kb_id, backend, bucket, key, version_id):
    return (str(kb_id), str(backend), str(bucket), str(key), str(version_id))


def _v(key, kind="VERSION", version_id="v1"):
    return {"key": key, "kind": kind, "version_id": version_id}


async def _explicit_retry(service, *, tenant_id=TENANT_ID, command_id=COMMAND_ID):
    """Simulate the explicit DisposeTenantKB retry path (not the reconciler)."""
    await disposal_repo.reset_blocked_object_versions_for_command_in_tx(
        None, tenant_id=tenant_id, command_id=command_id
    )


async def _process_to_terminal(service, *, max_calls=8, tenant_id=TENANT_ID,
                               command_id=COMMAND_ID):
    """Advance the close worker until it stops making retryable progress."""
    result = None
    for _ in range(max_calls):
        result = await service.process(
            tenant_id=tenant_id, command_id=command_id
        )
        if result is None:
            return result
        if result["phase"] in ("SUCCEEDED", "REVIEW", "CANCELLED", "TERMINATED"):
            break
        if not result.get("retryable", True):
            break
    return result


def _install_fakes(monkeypatch, state) -> None:
    async def get_command(conn, *, tenant_id, command_id):
        command = state["command"]
        if str(command["tenant_id"]) != str(tenant_id):
            return None
        if str(command["command_id"]) != str(command_id):
            return None
        return dict(command)

    async def get_tenant_fence(conn, *, tenant_id, scope_key=None):
        return dict(state["fence"])

    async def lock_tenant_fence(conn, *, tenant_id, scope_key=None):
        return dict(state["fence"])

    async def has_succeeded_drain(conn, *, tenant_id, scope_key, operation_id):
        return bool(state["drain_ok"])

    async def get_drain_status(conn, *, tenant_id, command_id):
        return dict(state["drain_status"])

    async def update_command(conn, *, command_id, **kwargs):
        command = state["command"]
        command["phase"] = kwargs.get("phase", command["phase"])
        command["effect"] = kwargs.get("effect")
        command["owner_phase"] = kwargs.get("owner_phase")
        command["reason_code"] = kwargs.get("reason_code") or ""
        command["reason_message"] = kwargs.get("reason_message") or ""
        command["retryable"] = bool(kwargs.get("retryable", True))
        command["result_ref"] = kwargs.get("result_ref")
        command["observed_at"] = datetime.now(timezone.utc)
        return dict(command)

    async def list_kbs(conn, *, tenant_id):
        return [dict(kb) for kb in state["kbs"].values()]

    async def count_docs(conn, *, tenant_id):
        return int(state["docs"])

    async def list_work(conn, *, tenant_id):
        return [dict(w) for w in state["works"]]

    async def list_issues(conn, *, tenant_id):
        return [dict(i) for i in state["issues"]]

    async def list_targets(conn, *, tenant_id):
        return list(state["targets"])

    async def list_items(conn, *, tenant_id, command_id=None):
        items = [dict(i) for i in state["items"].values()]
        if command_id:
            items = [
                i
                for i in items
                if str(i.get("tenant_close_command_id") or "") == str(command_id)
                or str(i.get("command_id") or "") == str(command_id)
            ]
        return items

    async def get_item(conn, *, tenant_id, kb_id, for_update=False):
        item = state["items"].get(str(kb_id))
        return dict(item) if item is not None else None

    async def reserve(conn, **kwargs):
        state["events"].append("reserve")
        kb_id = str(kwargs["kb_id"])
        existing = state["items"].get(kb_id)
        if existing is not None:
            if str(existing["disposition"]) != str(kwargs["disposition"]):
                raise disposal_repo.DisposalConflictError(
                    "different disposition"
                )
            existing_close = existing.get("tenant_close_command_id")
            new_close = kwargs.get("tenant_close_command_id")
            if existing_close and new_close and str(existing_close) != str(new_close):
                raise disposal_repo.DisposalConflictError(
                    "different close command"
                )
            existing_target = existing.get("vector_store_id")
            new_target = kwargs.get("vector_store_id")
            if (
                existing_target
                and new_target
                and str(existing_target) != str(new_target)
            ):
                raise disposal_repo.DisposalConflictError(
                    "different target"
                )
            if existing_close is None and new_close:
                existing["source_snapshot"] = dict(
                    existing.get("source_snapshot") or {}
                )
                existing["source_snapshot"]["ordinary_delete_result"] = {
                    "catalog_phase": existing["catalog_phase"],
                    "vector_phase": existing["vector_phase"],
                    "object_phase": existing["object_phase"],
                }
                existing["tenant_close_command_id"] = new_close
                existing["vector_phase"] = "PENDING"
                existing["object_phase"] = "PENDING"
                existing["last_error"] = None
            if not existing_target and new_target:
                if existing.get("vector_create_outcome") == "ABSENT":
                    existing["vector_phase"] = "PENDING"
                    existing["source_snapshot"] = dict(
                        existing.get("source_snapshot") or {}
                    )
                    existing["source_snapshot"]["late_target"] = new_target
                existing["vector_store_id"] = new_target
                existing["vector_identity_source"] = kwargs.get(
                    "vector_identity_source"
                )
                existing["vector_create_outcome"] = (
                    kwargs.get("vector_create_outcome") or "UNKNOWN"
                )
                existing["vector_target_checked_at"] = kwargs.get(
                    "vector_target_checked_at"
                )
            elif (
                existing_target
                and not new_target
                and kwargs.get("vector_create_outcome") == "ABSENT"
                and existing.get("vector_create_outcome") != "PRESENT"
            ):
                existing["vector_store_id"] = None
                existing["vector_create_outcome"] = "ABSENT"
                existing["vector_identity_source"] = kwargs.get(
                    "vector_identity_source"
                )
                existing["vector_target_checked_at"] = kwargs.get(
                    "vector_target_checked_at"
                )
                existing["vector_phase"] = "PENDING"
                existing["last_error"] = None
            elif (
                not new_target
                and kwargs.get("vector_create_outcome") == "ABSENT"
                and existing.get("vector_create_outcome") != "PRESENT"
            ):
                existing["vector_create_outcome"] = "ABSENT"
                existing["vector_identity_source"] = kwargs.get(
                    "vector_identity_source"
                )
            new_error = kwargs.get("last_error")
            if new_error:
                existing["last_error"] = new_error
            elif existing.get("last_error") in (
                disposal_repo.ORIGINAL_TARGET_UNKNOWN,
                lifecycle_repo.KB_CREATE_IN_PROGRESS,
                lifecycle_repo.KB_CREATE_RESULT_UNKNOWN,
            ):
                existing["last_error"] = None
                if existing["vector_phase"] == "BLOCKED":
                    existing["vector_phase"] = "PENDING"
            if (
                existing.get("vector_store_id")
                and not existing.get("last_error")
                and existing["vector_phase"] == "BLOCKED"
            ):
                existing["vector_phase"] = "PENDING"
            return dict(existing)
        item = _item(
            kb_id=kb_id,
            command_id=kwargs.get("command_id"),
            tenant_close_command_id=kwargs.get("tenant_close_command_id"),
            vector_store_id=kwargs.get("vector_store_id"),
            vector_backend_ref=kwargs.get("vector_backend_ref"),
            vector_identity_source=kwargs.get("vector_identity_source"),
            vector_original_work_id=kwargs.get("vector_original_work_id"),
            vector_create_outcome=kwargs.get("vector_create_outcome") or "UNKNOWN",
            vector_target_checked_at=kwargs.get("vector_target_checked_at"),
            object_prefix=kwargs["object_prefix"],
            storage_backend_ref=kwargs.get("storage_backend_ref"),
            disposition=kwargs["disposition"],
            source_snapshot=kwargs.get("source_snapshot") or {},
            last_error=kwargs.get("last_error"),
        )
        state["items"][kb_id] = item
        return dict(item)

    async def apply_catalog(conn, *, tenant_id, kb_id, **kwargs):
        state["events"].append("catalog")
        item = state["items"][str(kb_id)]
        for key in (
            "vector_store_id",
            "vector_backend_ref",
            "vector_identity_source",
            "vector_original_work_id",
            "vector_create_outcome",
            "vector_target_checked_at",
            "source_snapshot",
            "result_ref",
        ):
            if key in kwargs:
                item[key] = kwargs[key]
        item["catalog_phase"] = "DONE"
        item["last_error"] = None
        return list(state["sessions"])

    async def mark_catalog_blocked(conn, *, tenant_id, kb_id, last_error):
        item = state["items"][str(kb_id)]
        item["catalog_phase"] = "BLOCKED"
        item["last_error"] = last_error
        return dict(item)

    async def mark_catalog_done(conn, *, tenant_id, kb_id, result_ref=None):
        item = state["items"][str(kb_id)]
        item["catalog_phase"] = "DONE"
        item["last_error"] = None
        if result_ref:
            item["result_ref"] = result_ref
        return dict(item)

    async def mark_vector_done(conn, *, tenant_id, kb_id, checked_at=None):
        item = state["items"][str(kb_id)]
        item["vector_phase"] = "DONE"
        item["vector_target_checked_at"] = checked_at or datetime.now(
            timezone.utc
        )
        item["last_error"] = None
        return dict(item)

    async def mark_vector_blocked(
        conn, *, tenant_id, kb_id, last_error, checked_at=None
    ):
        item = state["items"][str(kb_id)]
        item["vector_phase"] = "BLOCKED"
        item["last_error"] = last_error
        return dict(item)

    async def mark_object_done(conn, *, tenant_id, kb_id):
        item = state["items"][str(kb_id)]
        item["object_phase"] = "DONE"
        item["last_error"] = None
        return dict(item)

    async def mark_object_blocked(conn, *, tenant_id, kb_id, last_error):
        item = state["items"][str(kb_id)]
        item["object_phase"] = "BLOCKED"
        item["last_error"] = last_error
        return dict(item)

    async def mark_item_review(conn, *, tenant_id, kb_id, last_error):
        item = state["items"][str(kb_id)]
        item["vector_phase"] = "BLOCKED"
        item["last_error"] = last_error
        return dict(item)

    async def mark_item_unresolved(conn, *, tenant_id, kb_id, last_error):
        item = state["items"][str(kb_id)]
        item["vector_phase"] = "BLOCKED"
        item["last_error"] = last_error
        return dict(item)

    # ── managed object-version journal (mirrors repository semantics) ──

    def _parent(kb_id, command_id=None):
        item = state["items"].get(str(kb_id))
        if item is None:
            return None
        if str(item.get("disposition") or "PURGE") != "PURGE":
            return None
        if command_id is not None and str(
            item.get("tenant_close_command_id") or ""
        ) != str(command_id):
            return None
        return item

    def _kinds(delete_kind):
        if delete_kind == "DATA":
            return ("UNVERSIONED", "VERSION")
        if delete_kind == "MARKER":
            return ("DELETE_MARKER",)
        raise ValueError(delete_kind)

    async def begin_scan(
        conn, *, tenant_id, kb_id, command_id, expected_generation, scan_kind
    ):
        item = _parent(kb_id, command_id)
        if item is None:
            return None
        if int(item.get("object_scan_generation") or 0) != int(
            expected_generation
        ):
            return None
        item["object_scan_generation"] = int(expected_generation) + 1
        item["object_scan_phase"] = scan_kind
        item["object_scan_cursor"] = {
            "scope_index": 0,
            "scope_complete": False,
        }
        item["object_verified_at"] = None
        item["object_phase"] = "RUNNING"
        item["last_error"] = None
        return dict(item)

    async def upsert_versions(
        conn, *, tenant_id, kb_id, command_id, generation, entries
    ):
        item = _parent(kb_id, command_id)
        if item is None:
            raise LookupError("parent missing")
        if int(item.get("object_scan_generation") or 0) != int(generation):
            raise disposal_repo.StaleObjectScanError("stale generation")
        if len(entries) > 100:
            raise ValueError("at most 100")
        state["upsert_batches"].append(len(entries))
        for entry in entries:
            key = _version_key(
                kb_id,
                entry["storage_backend_ref"],
                entry["bucket"],
                entry["object_key"],
                entry["object_version_id"],
            )
            existing = state["versions"].get(key)
            if existing is not None:
                if existing["version_kind"] != entry["version_kind"]:
                    raise disposal_repo.ObjectVersionIdentityConflictError(
                        "kind conflict"
                    )
                existing["last_seen_generation"] = max(
                    int(existing["last_seen_generation"]), int(generation)
                )
                continue
            state["versions"][key] = {
                "id": str(uuid.uuid4()),
                "disposal_id": item["id"],
                "tenant_id": tenant_id,
                "kb_id": kb_id,
                "storage_backend_ref": entry["storage_backend_ref"],
                "bucket": entry["bucket"],
                "object_key": entry["object_key"],
                "version_kind": entry["version_kind"],
                "object_version_id": entry["object_version_id"],
                "phase": "PENDING",
                "first_seen_generation": int(generation),
                "last_seen_generation": int(generation),
                "last_error": None,
                "deleted_observed_at": None,
            }
        return len(entries)

    async def list_pending(
        conn, *, tenant_id, kb_id, command_id, delete_kind, limit=100
    ):
        if _parent(kb_id, command_id) is None:
            return []
        kinds = _kinds(delete_kind)
        rows = [
            dict(row)
            for row in state["versions"].values()
            if str(row["kb_id"]) == str(kb_id)
            and row["version_kind"] in kinds
            and row["phase"] == "PENDING"
        ]
        rows.sort(key=lambda row: row["id"])
        rows = rows[: int(limit)]
        state["pending_list_calls"].append([row["id"] for row in rows])
        return rows

    async def mark_version_result(
        conn,
        *,
        tenant_id,
        kb_id,
        command_id,
        row_id,
        expected_phase,
        result,
        last_error=None,
    ):
        if result not in ("DELETE_ACKED", "BLOCKED"):
            raise ValueError("invalid result")
        if _parent(kb_id, command_id) is None:
            return None
        for row in state["versions"].values():
            if (
                row["id"] == str(row_id)
                and str(row["kb_id"]) == str(kb_id)
                and row["phase"] == expected_phase
            ):
                row["phase"] = result
                row["last_error"] = last_error
                return dict(row)
        return None

    async def reset_blocked(
        conn, *, tenant_id, kb_id, command_id, generation, delete_kind
    ):
        item = _parent(kb_id, command_id)
        if item is None:
            raise LookupError("parent missing")
        if int(item.get("object_scan_generation") or 0) != int(generation):
            raise disposal_repo.StaleObjectScanError("stale generation")
        kinds = _kinds(delete_kind)
        count = 0
        for row in state["versions"].values():
            if (
                str(row["kb_id"]) == str(kb_id)
                and row["version_kind"] in kinds
                and row["phase"] == "BLOCKED"
            ):
                row["phase"] = "PENDING"
                count += 1
        return count

    async def reset_blocked_for_command(conn, *, tenant_id, command_id):
        count = 0
        for row in state["versions"].values():
            if row["phase"] == "BLOCKED":
                row["phase"] = "PENDING"
                count += 1
        return count

    async def complete_scan(
        conn, *, tenant_id, kb_id, command_id, generation, scan_kind
    ):
        item = _parent(kb_id, command_id)
        if item is None:
            raise LookupError("parent missing")
        gen = int(generation)
        if int(item.get("object_scan_generation") or 0) != gen:
            return None
        rows = [
            row
            for row in state["versions"].values()
            if str(row["kb_id"]) == str(kb_id)
        ]
        if scan_kind == "VERIFY_DATA":
            kinds = ("UNVERSIONED", "VERSION")
        elif scan_kind == "FINAL_SCAN":
            kinds = ("UNVERSIONED", "VERSION", "DELETE_MARKER")
        else:
            kinds = ()
        now = datetime.now(timezone.utc)
        for row in rows:
            if row["version_kind"] not in kinds:
                continue
            if (
                int(row["last_seen_generation"]) < gen
                and row["phase"] != "DELETED"
            ):
                row["phase"] = "DELETED"
                row["deleted_observed_at"] = now
                row["last_error"] = None
            if (
                row["phase"] == "DELETE_ACKED"
                and int(row["last_seen_generation"]) == gen
            ):
                row["phase"] = "PENDING"
        reappeared = (
            sum(
                1
                for row in rows
                if row["phase"] == "DELETED"
                and int(row["last_seen_generation"]) == gen
            )
            if kinds
            else 0
        )
        content_remaining = sum(
            1
            for row in rows
            if row["version_kind"] in ("UNVERSIONED", "VERSION")
            and row["phase"] != "DELETED"
        )
        marker_remaining = sum(
            1
            for row in rows
            if row["version_kind"] == "DELETE_MARKER"
            and row["phase"] != "DELETED"
        )
        blocked_rows = (
            [
                row
                for row in rows
                if row["phase"] == "BLOCKED"
                and row["version_kind"] in kinds
            ]
            if kinds
            else []
        )
        blocked = len(blocked_rows)
        blocked_errors = [
            row.get("last_error")
            for row in blocked_rows
            if row.get("last_error")
        ]
        complete = False
        if scan_kind == "INVENTORY":
            next_phase = "DELETE_DATA"
        elif scan_kind == "VERIFY_DATA":
            next_phase = (
                "DELETE_DATA"
                if content_remaining or reappeared
                else "DELETE_MARKERS"
            )
        elif reappeared:
            if content_remaining:
                next_phase = "DELETE_DATA"
            elif marker_remaining:
                next_phase = "DELETE_MARKERS"
            else:
                next_phase = "FINAL_SCAN"
        elif content_remaining:
            next_phase = "DELETE_DATA"
        elif marker_remaining:
            next_phase = "DELETE_MARKERS"
        else:
            next_phase = "COMPLETE"
            complete = True
        item["object_scan_complete_generation"] = gen
        item["object_scan_cursor"] = {
            "scope_index": 0,
            "scope_complete": True,
        }
        item["object_scan_phase"] = next_phase
        if complete:
            item["object_verified_at"] = now
        return {
            "item": dict(item),
            "content_remaining": content_remaining,
            "marker_remaining": marker_remaining,
            "reappeared": reappeared,
            "blocked": blocked,
            "blocked_errors": blocked_errors,
            "next_phase": next_phase,
            "complete": complete,
        }

    async def observe(conn, *, tenant_id, command_id):
        items = await list_items(conn, tenant_id=tenant_id, command_id=command_id)
        all_done = bool(items) and all(
            i["catalog_phase"] == "DONE"
            and i["vector_phase"] == "DONE"
            and i["object_phase"] == "DONE"
            and i.get("object_verified_at") is not None
            for i in items
        )
        unresolved = [
            i
            for i in items
            if i.get("vector_create_outcome") == "UNKNOWN"
            or not i.get("vector_identity_source")
        ]
        blocked = [
            i
            for i in items
            if "BLOCKED"
            in {i["catalog_phase"], i["vector_phase"], i["object_phase"]}
            and i not in unresolved
        ]
        conflicts = [
            i
            for i in items
            if disposal_repo.ORIGINAL_TARGET_CONFLICT
            in str(i.get("last_error") or "")
            or disposal_repo.DISPOSAL_INTENT_CONFLICT
            in str(i.get("last_error") or "")
        ]
        return {
            "items": items,
            "item_count": len(items),
            "all_done": all_done,
            "unresolved": unresolved,
            "blocked": blocked,
            "conflicts": conflicts,
            "has_conflict": bool(conflicts),
            "has_unresolved": bool(unresolved),
            "has_blocked": bool(blocked),
        }

    monkeypatch.setattr(lifecycle_repo, "get_command", get_command)
    monkeypatch.setattr(lifecycle_repo, "get_tenant_fence", get_tenant_fence)
    monkeypatch.setattr(lifecycle_repo, "lock_tenant_fence", lock_tenant_fence)
    monkeypatch.setattr(lifecycle_repo, "has_succeeded_drain", has_succeeded_drain)
    monkeypatch.setattr(lifecycle_repo, "get_drain_status", get_drain_status)
    monkeypatch.setattr(
        lifecycle_repo, "update_command_result_in_tx", update_command
    )
    monkeypatch.setattr(
        lifecycle_repo, "list_kbs_for_disposition", list_kbs
    )
    monkeypatch.setattr(
        lifecycle_repo, "count_documents_for_disposition", count_docs
    )
    monkeypatch.setattr(lifecycle_repo, "list_tenant_work", list_work)
    monkeypatch.setattr(
        lifecycle_repo, "list_pending_upload_issues", list_issues
    )
    monkeypatch.setattr(
        disposal_repo, "list_disposal_target_ids", list_targets
    )
    monkeypatch.setattr(disposal_repo, "list_disposal_items", list_items)
    monkeypatch.setattr(disposal_repo, "get_disposal_item", get_item)
    monkeypatch.setattr(disposal_repo, "reserve_kb_disposal_in_tx", reserve)
    monkeypatch.setattr(
        disposal_repo, "apply_catalog_disposal", apply_catalog
    )
    monkeypatch.setattr(
        disposal_repo, "mark_catalog_blocked_in_tx", mark_catalog_blocked
    )
    monkeypatch.setattr(
        disposal_repo, "mark_catalog_disposed_in_tx", mark_catalog_done
    )
    monkeypatch.setattr(
        disposal_repo, "mark_vector_disposed_in_tx", mark_vector_done
    )
    monkeypatch.setattr(
        disposal_repo, "mark_vector_blocked_in_tx", mark_vector_blocked
    )
    monkeypatch.setattr(
        disposal_repo, "mark_object_disposed_in_tx", mark_object_done
    )
    monkeypatch.setattr(
        disposal_repo, "mark_object_blocked_in_tx", mark_object_blocked
    )
    monkeypatch.setattr(
        disposal_repo, "mark_item_review_in_tx", mark_item_review
    )
    monkeypatch.setattr(
        disposal_repo, "mark_item_unresolved_in_tx", mark_item_unresolved
    )
    monkeypatch.setattr(disposal_repo, "begin_object_scan_in_tx", begin_scan)
    monkeypatch.setattr(
        disposal_repo, "upsert_object_version_items_in_tx", upsert_versions
    )
    monkeypatch.setattr(
        disposal_repo, "list_pending_object_versions", list_pending
    )
    monkeypatch.setattr(
        disposal_repo, "mark_object_version_result_in_tx", mark_version_result
    )
    monkeypatch.setattr(
        disposal_repo, "reset_blocked_object_versions_in_tx", reset_blocked
    )
    monkeypatch.setattr(
        disposal_repo,
        "reset_blocked_object_versions_for_command_in_tx",
        reset_blocked_for_command,
    )
    monkeypatch.setattr(
        disposal_repo, "complete_object_scan_in_tx", complete_scan
    )
    monkeypatch.setattr(disposal_repo, "observe_disposal", observe)


def _service(vector_store, object_store):
    return KBDisposalService(
        pool=_Pool(), vector_store=vector_store, object_store=object_store
    )


# ── migration surface ───────────────────────────────────────────────────────


def test_migration_017_declares_disposal_journal():
    migration = os.path.join(
        _SERVICE_ROOT, "migrations", "017_kb_disposal_items.sql"
    )
    with open(migration, encoding="utf-8") as fh:
        sql = fh.read()
    assert "CREATE TABLE IF NOT EXISTS kb_disposal_items" in sql
    for column in (
        "tenant_id",
        "kb_id",
        "id",
        "command_id",
        "tenant_close_command_id",
        "vector_store_id",
        "vector_backend_ref",
        "vector_identity_source",
        "vector_original_work_id",
        "vector_create_outcome",
        "vector_target_checked_at",
        "object_prefix",
        "storage_backend_ref",
        "disposition",
        "catalog_phase",
        "vector_phase",
        "object_phase",
        "source_snapshot",
        "last_error",
        "result_ref",
    ):
        assert column in sql
    assert "PRIMARY KEY (tenant_id, kb_id)" in sql
    assert "idx_kb_disposal_items_close_phases" in sql
    assert "GRANT SELECT, INSERT, UPDATE, DELETE ON kb_disposal_items TO ani_app" in sql


def test_version_scan_journal_migration_declares_expected_shape():
    migration = os.path.join(
        _SERVICE_ROOT, "migrations", "20261208123000_kb_disposal_object_versions.sql"
    )
    with open(migration, encoding="utf-8") as sql_file:
        sql = sql_file.read()
    for column in (
        "object_scan_phase",
        "object_scan_generation",
        "object_scan_complete_generation",
        "object_scan_cursor",
        "object_verified_at",
    ):
        assert column in sql
    assert "CREATE TABLE IF NOT EXISTS kb_disposal_object_versions" in sql
    for column in (
        "disposal_id",
        "tenant_id",
        "kb_id",
        "storage_backend_ref",
        "bucket",
        "object_key",
        "version_kind",
        "object_version_id",
        "phase",
        "first_seen_generation",
        "last_seen_generation",
        "last_error",
        "deleted_observed_at",
    ):
        assert column in sql
    assert (
        "UNIQUE (disposal_id, storage_backend_ref, bucket, object_key,\n"
        "                object_version_id)"
    ) in sql
    assert "ON DELETE RESTRICT" in sql
    assert "CHECK (phase <> 'DELETED' OR deleted_observed_at IS NOT NULL)" in sql
    assert "idx_kb_disposal_object_versions_pending" in sql
    assert (
        "GRANT SELECT, INSERT, UPDATE, DELETE ON "
        "kb_disposal_object_versions TO ani_app"
    ) in sql


class _VersionScanConn:
    """Minimal asyncpg-like conn for object-version repository SQL tests."""

    def __init__(self, *, parent=None, insert_row=None, existing_kind=None,
                 status="UPDATE 0"):
        self.calls: list[tuple[str, tuple]] = []
        self._parent = parent
        self._insert_row = insert_row
        self._existing_kind = existing_kind
        self._status = status

    async def fetchrow(self, sql, *args):
        self.calls.append((sql, args))
        if "FROM kb_disposal_items" in sql and "FOR UPDATE" in sql:
            return dict(self._parent) if self._parent is not None else None
        if "INSERT INTO kb_disposal_object_versions" in sql:
            return self._insert_row
        if "SELECT version_kind" in sql:
            if self._existing_kind is None:
                return None
            return {"version_kind": self._existing_kind}
        if "UPDATE kb_disposal_items" in sql:
            row = dict(self._parent or {})
            row["object_scan_phase"] = args[3] if len(args) > 3 else None
            row["object_verified_at"] = (
                datetime.now(timezone.utc) if len(args) > 4 and args[4] else None
            )
            return row
        return None

    async def fetch(self, sql, *args):
        self.calls.append((sql, args))
        return []

    async def fetchval(self, sql, *args):
        self.calls.append((sql, args))
        return 0

    async def execute(self, sql, *args):
        self.calls.append((sql, args))
        return self._status


def _scan_parent(**overrides):
    parent = {
        "id": str(uuid.uuid4()),
        "tenant_id": TENANT_ID,
        "kb_id": KB_ID,
        "tenant_close_command_id": COMMAND_ID,
        "storage_backend_ref": disposal_repo.object_backend_ref(),
        "object_prefix": f"{KB_ID}/",
        "disposition": "PURGE",
        "object_scan_generation": 1,
        "object_scan_complete_generation": 0,
        "object_scan_phase": "INVENTORY",
        "object_verified_at": None,
    }
    parent.update(overrides)
    return parent


@pytest.mark.asyncio
async def test_begin_object_scan_is_generation_cas_and_resets_cursor():
    conn = _VersionScanConn()
    await disposal_repo.begin_object_scan_in_tx(
        conn,
        tenant_id=TENANT_ID,
        kb_id=KB_ID,
        command_id=COMMAND_ID,
        expected_generation=3,
        scan_kind="VERIFY_DATA",
    )
    sql, args = conn.calls[0]
    assert "object_scan_generation = object_scan_generation + 1" in sql
    assert "AND object_scan_generation = $5" in sql
    assert "tenant_close_command_id = $3" in sql
    assert "disposition = 'PURGE'" in sql
    assert "scope_complete\": false" in sql
    assert args[-1] == 3
    assert args[3] == "VERIFY_DATA"


@pytest.mark.asyncio
async def test_upsert_object_versions_rejects_batch_over_100():
    conn = _VersionScanConn(parent=_scan_parent())
    with pytest.raises(ValueError, match="at most 100"):
        await disposal_repo.upsert_object_version_items_in_tx(
            conn,
            tenant_id=TENANT_ID,
            kb_id=KB_ID,
            command_id=COMMAND_ID,
            generation=1,
            entries=[{}] * 101,
        )
    assert conn.calls == []


@pytest.mark.asyncio
async def test_upsert_object_versions_detects_kind_conflict():
    parent = _scan_parent()
    conn = _VersionScanConn(parent=parent, existing_kind="DELETE_MARKER")
    with pytest.raises(
        disposal_repo.ObjectVersionIdentityConflictError,
        match="identity conflict",
    ):
        await disposal_repo.upsert_object_version_items_in_tx(
            conn,
            tenant_id=TENANT_ID,
            kb_id=KB_ID,
            command_id=COMMAND_ID,
            generation=1,
            entries=[
                {
                    "storage_backend_ref": parent["storage_backend_ref"],
                    "bucket": "ani-kb-docs",
                    "object_key": f"{KB_ID}/doc",
                    "version_kind": "VERSION",
                    "object_version_id": "v1",
                }
            ],
        )
    insert_sql, _ = next(
        (sql, args)
        for sql, args in conn.calls
        if "INSERT INTO kb_disposal_object_versions" in sql
    )
    assert "ON CONFLICT (disposal_id, storage_backend_ref, bucket," in insert_sql
    assert "version_kind" in insert_sql
    assert "GREATEST(" in insert_sql


@pytest.mark.asyncio
async def test_list_pending_object_versions_selects_only_pending_kind():
    conn = _VersionScanConn()
    await disposal_repo.list_pending_object_versions(
        conn,
        tenant_id=TENANT_ID,
        kb_id=KB_ID,
        command_id=COMMAND_ID,
        delete_kind="DATA",
    )
    sql, args = conn.calls[0]
    assert "v.phase = 'PENDING'" in sql
    assert "DELETE_ACKED" not in sql
    assert "DELETED" not in sql
    assert "BLOCKED" not in sql
    assert args[-2] == ["UNVERSIONED", "VERSION"]

    await disposal_repo.list_pending_object_versions(
        conn,
        tenant_id=TENANT_ID,
        kb_id=KB_ID,
        command_id=COMMAND_ID,
        delete_kind="MARKER",
    )
    sql, args = conn.calls[1]
    assert args[-2] == ["DELETE_MARKER"]


@pytest.mark.asyncio
async def test_mark_object_version_result_cannot_write_deleted():
    conn = _VersionScanConn()
    with pytest.raises(ValueError, match="DELETE_ACKED or BLOCKED"):
        await disposal_repo.mark_object_version_result_in_tx(
            conn,
            tenant_id=TENANT_ID,
            kb_id=KB_ID,
            command_id=COMMAND_ID,
            row_id=str(uuid.uuid4()),
            expected_phase="PENDING",
            result="DELETED",
        )
    assert conn.calls == []


@pytest.mark.asyncio
async def test_complete_verify_marks_only_content_deleted_and_requires_marker_phase():
    parent = _scan_parent(object_scan_generation=2)
    conn = _VersionScanConn(parent=parent)
    result = await disposal_repo.complete_object_scan_in_tx(
        conn,
        tenant_id=TENANT_ID,
        kb_id=KB_ID,
        command_id=COMMAND_ID,
        generation=2,
        scan_kind="VERIFY_DATA",
    )
    assert result is not None
    assert result["next_phase"] == "DELETE_MARKERS"
    assert result["complete"] is False
    delete_sql, delete_args = next(
        (sql, args)
        for sql, args in conn.calls
        if "SET phase = 'DELETED'" in sql
    )
    assert "version_kind = ANY($2::text[])" in delete_sql
    assert "last_seen_generation < $3" in delete_sql
    assert delete_args[1] == ["UNVERSIONED", "VERSION"]
    assert "DELETE_MARKER" not in delete_args[1]
    update_sql, update_args = next(
        (sql, args)
        for sql, args in conn.calls
        if "UPDATE kb_disposal_items" in sql
    )
    assert update_args[-1] is False  # not complete / no verified_at yet


@pytest.mark.asyncio
async def test_complete_final_scan_sets_verified_at_only_when_empty():
    parent = _scan_parent(object_scan_generation=4)
    conn = _VersionScanConn(parent=parent)
    result = await disposal_repo.complete_object_scan_in_tx(
        conn,
        tenant_id=TENANT_ID,
        kb_id=KB_ID,
        command_id=COMMAND_ID,
        generation=4,
        scan_kind="FINAL_SCAN",
    )
    assert result is not None
    assert result["next_phase"] == "COMPLETE"
    assert result["complete"] is True
    update_sql, update_args = next(
        (sql, args)
        for sql, args in conn.calls
        if "UPDATE kb_disposal_items" in sql
    )
    assert "object_verified_at = CASE" in update_sql
    assert update_args[-1] is True


@pytest.mark.asyncio
async def test_ordinary_delete_phase_update_cannot_override_close_adoption():
    """The guard makes a late ordinary-Delete best-effort update a no-op once
    a close command owns the row; the close re-verifies both external sides."""
    class _RecordingConn:
        def __init__(self):
            self.calls = []

        async def fetchrow(self, sql, *args):
            self.calls.append((sql, args))
            return None

    conn = _RecordingConn()
    await disposal_repo.mark_vector_disposed_in_tx(
        conn, tenant_id=TENANT_ID, kb_id=KB_ID, require_no_close=True
    )
    sql, args = conn.calls[0]
    assert "tenant_close_command_id IS NULL" in sql
    assert args[-1] is True


# ── full PURGE flow ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_purge_retires_catalog_vectors_and_objects(monkeypatch):
    state = _state()
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=True, events=state["events"])
    obj = _ObjectStore(
        versions=[
            _v(f"{KB_ID}/doc", "VERSION", "v1"),
            _v(f"{KB_ID}/doc", "UNVERSIONED", ""),
            _v(f"{KB_ID}/doc/images/1.png", "VERSION", "v2"),
        ],
        events=state["events"],
    )
    service = _service(vector, obj)

    result = await _process_to_terminal(service)

    assert result["phase"] == "SUCCEEDED"
    assert result["effect"] == "RETIRED"
    assert result["retryable"] is False
    item = state["items"][KB_ID]
    assert item["catalog_phase"] == "DONE"
    assert item["vector_phase"] == "DONE"
    assert item["object_phase"] == "DONE"
    assert item["object_scan_phase"] == "COMPLETE"
    assert item["object_verified_at"] is not None
    assert (
        item["object_scan_complete_generation"]
        == item["object_scan_generation"]
        == 3
    )
    assert vector.drops == [COLLECTION]
    assert {
        (call["object_key"], call["version_kind"], call["object_version_id"])
        for call in obj.delete_calls
    } == {
        (f"{KB_ID}/doc", "VERSION", "v1"),
        (f"{KB_ID}/doc", "UNVERSIONED", ""),
        (f"{KB_ID}/doc/images/1.png", "VERSION", "v2"),
    }
    assert obj.versions == []
    # The catalog target and collection are handled before any version delete.
    first_delete = next(
        i
        for i, event in enumerate(state["events"])
        if event.startswith("delete:")
    )
    assert state["events"].index("catalog") < first_delete
    assert state["events"].index(f"drop:{COLLECTION}") < first_delete


@pytest.mark.asyncio
async def test_vector_failure_keeps_command_blocked_and_resumes_same_target(
    monkeypatch,
):
    state = _state()
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=True, fail_drop=1)
    obj = _ObjectStore(versions=[_v(f"{KB_ID}/doc")])
    service = _service(vector, obj)

    first = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)
    assert first["phase"] == "BLOCKED"
    assert first["reason_code"] == disposal_repo.VECTOR_DISPOSAL_FAILED
    assert first["retryable"] is True
    item = state["items"][KB_ID]
    assert item["catalog_phase"] == "DONE"
    assert item["vector_phase"] == "BLOCKED"
    persisted_target = item["vector_store_id"]
    assert persisted_target == COLLECTION

    second = await _process_to_terminal(service)
    assert second["phase"] == "SUCCEEDED"
    assert second["effect"] == "RETIRED"
    assert vector.drops == [COLLECTION, COLLECTION]
    assert state["items"][KB_ID]["vector_store_id"] == persisted_target
    # Catalog already finished; the retry starts from the persisted target.
    assert state["events"].count("catalog") == 1


@pytest.mark.asyncio
async def test_object_failure_keeps_version_identity_and_resumes(monkeypatch):
    state = _state()
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=True)
    obj = _ObjectStore(
        versions=[_v(f"{KB_ID}/a", "VERSION", "va"),
                  _v(f"{KB_ID}/b", "VERSION", "vb")],
        fail_remove=1,
    )
    service = _service(vector, obj)

    first = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)
    assert first["phase"] == "BLOCKED"
    assert first["reason_code"] == disposal_repo.OBJECT_DISPOSAL_FAILED
    item = state["items"][KB_ID]
    assert item["object_phase"] == "BLOCKED"
    blocked = [
        row for row in state["versions"].values() if row["phase"] == "BLOCKED"
    ]
    assert len(blocked) == 1
    assert blocked[0]["version_kind"] == "VERSION"
    # The failed version identity is retained, not replaced by a current key.
    retained = (blocked[0]["object_key"], blocked[0]["object_version_id"])

    # The periodic reconciler must not reset the BLOCKED identity by itself.
    def retained_attempts():
        return sum(
            1 for call in obj.delete_calls
            if (call["object_key"], call["object_version_id"]) == retained
        )
    attempts_before = retained_attempts()
    still = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)
    assert still["phase"] == "BLOCKED"
    assert still["reason_code"] == disposal_repo.OBJECT_DISPOSAL_FAILED
    assert "object version removal failed" in state["items"][KB_ID]["last_error"]
    assert retained_attempts() == attempts_before

    await _explicit_retry(service)
    second = await _process_to_terminal(service)
    assert second["phase"] == "SUCCEEDED"
    attempted = [
        (call["object_key"], call["object_version_id"])
        for call in obj.delete_calls
    ]
    assert attempted.count(retained) == 2  # failed once, retried once
    assert len(attempted) == 3
    assert obj.versions == []
    assert state["items"][KB_ID]["object_phase"] == "DONE"
    assert state["items"][KB_ID]["object_verified_at"] is not None


@pytest.mark.asyncio
async def test_versioned_bucket_retires_versions_and_markers(monkeypatch):
    """O15 execution side: Enabled no longer blocks; exact version ids are
    deleted and the parent completes only after the final empty scan."""
    state = _state()
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=True)
    obj = _ObjectStore(
        versions=[
            _v(f"{KB_ID}/doc", "VERSION", "v1"),
            _v(f"{KB_ID}/doc", "VERSION", "v2"),
            _v(f"{KB_ID}/doc", "DELETE_MARKER", "dm1"),
        ],
        versioning="Enabled",
    )
    service = _service(vector, obj)

    result = await _process_to_terminal(service)

    assert result["phase"] == "SUCCEEDED"
    assert result["effect"] == "RETIRED"
    item = state["items"][KB_ID]
    assert item["object_phase"] == "DONE"
    assert item["object_verified_at"] is not None
    assert {
        (call["version_kind"], call["object_version_id"])
        for call in obj.delete_calls
    } == {
        ("VERSION", "v1"),
        ("VERSION", "v2"),
        ("DELETE_MARKER", "dm1"),
    }
    assert obj.versions == []


@pytest.mark.asyncio
async def test_marker_only_bucket_is_non_empty_and_completes(monkeypatch):
    state = _state()
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=True)
    obj = _ObjectStore(
        versions=[_v(f"{KB_ID}/doc", "DELETE_MARKER", "dm1")],
        versioning="Suspended",
    )
    service = _service(vector, obj)

    result = await _process_to_terminal(service)

    assert result["phase"] == "SUCCEEDED"
    assert result["effect"] == "RETIRED"
    assert [call["version_kind"] for call in obj.delete_calls] == [
        "DELETE_MARKER"
    ]
    assert state["items"][KB_ID]["object_verified_at"] is not None


@pytest.mark.asyncio
async def test_same_key_150_versions_all_registered_and_deleted(monkeypatch):
    state = _state()
    _install_fakes(monkeypatch, state)
    obj = _ObjectStore(
        versions=[
            _v(f"{KB_ID}/same-key", "VERSION", f"v{i:03d}")
            for i in range(150)
        ]
        + [
            _v(f"{KB_ID}/same-key", "DELETE_MARKER", "dm1"),
            _v(f"{KB_ID}/same-key", "DELETE_MARKER", "dm2"),
        ]
    )
    service = _service(_VectorStore(present=True), obj)

    result = await _process_to_terminal(service)

    assert result["phase"] == "SUCCEEDED"
    rows = list(state["versions"].values())
    assert len(rows) == 152
    assert all(row["phase"] == "DELETED" for row in rows)
    assert all(row["first_seen_generation"] > 0 for row in rows)
    assert len(obj.delete_calls) == 152
    # The inventory itself is persisted in <=100 batches; no single giant
    # transaction/list conversion.
    assert state["upsert_batches"][0] == 100
    assert max(state["upsert_batches"]) <= 100
    assert obj.versions == []
    assert {
        call["version_kind"] for call in obj.delete_calls
    } == {"VERSION", "DELETE_MARKER"}


@pytest.mark.asyncio
async def test_acked_first_batch_is_not_reselected(monkeypatch):
    state = _state()
    _install_fakes(monkeypatch, state)
    obj = _ObjectStore(
        versions=[
            _v(f"{KB_ID}/same-key", "VERSION", f"v{i:03d}")
            for i in range(150)
        ]
    )
    service = _service(_VectorStore(present=True), obj)

    result = await _process_to_terminal(service)

    assert result["phase"] == "SUCCEEDED"
    first, second = state["pending_list_calls"][:2]
    assert len(first) == 100
    assert len(second) == 50
    assert set(first).isdisjoint(second)
    # Every physical version was deleted exactly once; ACKED rows never
    # re-enter a delete batch.
    assert len(obj.delete_calls) == 150
    attempted = [
        (call["object_key"], call["object_version_id"])
        for call in obj.delete_calls
    ]
    assert len(set(attempted)) == 150


@pytest.mark.asyncio
async def test_enumeration_interruption_restarts_full_scope_in_new_generation(
    monkeypatch,
):
    state = _state()
    _install_fakes(monkeypatch, state)
    versions = [
        _v(f"{KB_ID}/same-key", "VERSION", f"v{i:03d}") for i in range(150)
    ]
    obj = _ObjectStore(versions=versions, enumerate_fail_after=120)
    service = _service(_VectorStore(present=True), obj)

    first = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)

    assert first["phase"] == "BLOCKED"
    assert first["reason_code"] == disposal_repo.OBJECT_DISPOSAL_FAILED
    item = state["items"][KB_ID]
    assert item["object_scan_generation"] == 1
    assert item["object_scan_complete_generation"] == 0
    assert item["object_scan_phase"] == "INVENTORY"
    assert len(state["versions"]) == 100  # first short batch committed
    assert all(
        row["last_seen_generation"] == 1
        for row in state["versions"].values()
    )
    assert len(obj.delete_calls) == 0

    obj.enumerate_fail_after = None
    result = await _process_to_terminal(service)

    assert result["phase"] == "SUCCEEDED"
    assert state["items"][KB_ID]["object_scan_generation"] >= 2
    assert (
        state["items"][KB_ID]["object_scan_complete_generation"]
        == state["items"][KB_ID]["object_scan_generation"]
    )
    assert len(state["versions"]) == 150
    assert all(
        row["phase"] == "DELETED"
        and row["last_seen_generation"] >= 2
        for row in state["versions"].values()
    )
    # New generation re-listed from the range start (not a saved last key).
    assert obj.scan_count >= 3
    assert len(obj.delete_calls) == 150


@pytest.mark.asyncio
async def test_content_delete_failure_does_not_delete_markers(monkeypatch):
    state = _state()
    _install_fakes(monkeypatch, state)
    content_key = f"{KB_ID}/content"
    marker_key = f"{KB_ID}/marker"
    obj = _ObjectStore(
        versions=[
            _v(content_key, "VERSION", "v1"),
            _v(marker_key, "DELETE_MARKER", "dm1"),
        ],
        fail_keys={content_key},
    )
    service = _service(_VectorStore(present=True), obj)

    first = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)

    assert first["phase"] == "BLOCKED"
    assert first["reason_code"] == disposal_repo.OBJECT_DISPOSAL_FAILED
    assert state["items"][KB_ID]["object_phase"] == "BLOCKED"
    assert {
        (call["object_key"], call["version_kind"])
        for call in obj.delete_calls
    } == {(content_key, "VERSION")}
    assert not [
        row
        for row in state["versions"].values()
        if row["version_kind"] == "DELETE_MARKER"
        and row["phase"] != "PENDING"
    ]

    obj._fail_keys = set()
    # The periodic reconciler must not reset the BLOCKED content identity.
    def content_attempts():
        return sum(
            1 for call in obj.delete_calls
            if call["object_key"] == content_key
            and call["version_kind"] == "VERSION"
        )
    attempts_before = content_attempts()
    still = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)
    assert still["phase"] in ("BLOCKED", "RUNNING")
    assert content_attempts() == attempts_before

    await _explicit_retry(service)
    result = await _process_to_terminal(service)

    assert result["phase"] == "SUCCEEDED"
    calls = [
        (call["object_key"], call["version_kind"])
        for call in obj.delete_calls
    ]
    assert calls.index((content_key, "VERSION")) < calls.index(
        (marker_key, "DELETE_MARKER")
    )
    assert obj.versions == []


@pytest.mark.asyncio
async def test_external_delete_accepted_then_worker_dies_recovers_by_rescan(
    monkeypatch,
):
    state = _state()
    _install_fakes(monkeypatch, state)
    key = f"{KB_ID}/doc"
    obj = _ObjectStore(
        versions=[_v(key, "VERSION", "v1")], cancel_after_delete=1
    )
    service = _service(_VectorStore(present=True), obj)

    with pytest.raises(asyncio.CancelledError):
        await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)

    # The external delete succeeded but the process died before ACK was
    # persisted; the child keeps its exact identity as PENDING.
    row = next(iter(state["versions"].values()))
    assert row["phase"] == "PENDING"
    assert row["object_version_id"] == "v1"
    assert obj.versions == []

    result = await _process_to_terminal(service)

    assert result["phase"] == "SUCCEEDED"
    row = next(iter(state["versions"].values()))
    assert row["phase"] == "DELETED"
    assert row["deleted_observed_at"] is not None
    assert state["items"][KB_ID]["object_verified_at"] is not None


@pytest.mark.asyncio
async def test_deleted_version_reappearing_blocks_completion(monkeypatch):
    state = _state()
    _install_fakes(monkeypatch, state)
    key = f"{KB_ID}/doc"
    obj = _ObjectStore(
        versions=[_v(key, "VERSION", "v1")],
        # The third complete scan is FINAL_SCAN; re-observing an already
        # DELETED identity must not silently resurrect it.
        added_before_scan={3: [(key, "VERSION", "v1")]},
    )
    service = _service(_VectorStore(present=True), obj)

    first = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)
    assert first["phase"] == "RUNNING"
    result = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)

    assert result["phase"] == "BLOCKED"
    assert result["reason_code"] == disposal_repo.OBJECT_DISPOSAL_FAILED
    item = state["items"][KB_ID]
    assert "reappeared" in item["last_error"]
    assert item["object_phase"] == "BLOCKED"
    assert item["object_verified_at"] is None
    row = next(iter(state["versions"].values()))
    assert row["phase"] == "DELETED"
    assert row["last_seen_generation"] == item["object_scan_generation"]


@pytest.mark.asyncio
async def test_acked_content_still_present_next_rescan_keeps_blocking_markers(
    monkeypatch,
):
    state = _state()
    _install_fakes(monkeypatch, state)
    content_key = f"{KB_ID}/content"
    marker_key = f"{KB_ID}/marker"
    obj = _ObjectStore(
        versions=[
            _v(content_key, "VERSION", "v1"),
            _v(marker_key, "DELETE_MARKER", "dm1"),
        ],
        never_delete=True,
    )
    service = _service(_VectorStore(present=True), obj)

    result = None
    for _ in range(3):
        result = await service.process(
            tenant_id=TENANT_ID, command_id=COMMAND_ID
        )

    # The delete API "succeeded" but the complete VERIFY_DATA scan still sees
    # the content; ACKED must go back to PENDING, the parent stays unfinished
    # and no marker delete is ever issued.
    assert result["phase"] == "RUNNING"
    item = state["items"][KB_ID]
    assert item["object_phase"] != "DONE"
    assert item["object_verified_at"] is None
    assert item["object_scan_phase"] in ("DELETE_DATA",)
    assert {
        (call["object_key"], call["version_kind"])
        for call in obj.delete_calls
    } == {(content_key, "VERSION")}
    content = next(
        row
        for row in state["versions"].values()
        if row["version_kind"] == "VERSION"
    )
    assert content["phase"] == "PENDING"
    marker = next(
        row
        for row in state["versions"].values()
        if row["version_kind"] == "DELETE_MARKER"
    )
    assert marker["phase"] == "PENDING"


@pytest.mark.asyncio
async def test_final_scan_new_version_is_registered_and_retired(monkeypatch):
    state = _state()
    _install_fakes(monkeypatch, state)
    late_key = f"{KB_ID}/late-version"
    obj = _ObjectStore(
        versions=[_v(f"{KB_ID}/doc", "VERSION", "v1")],
        # A complete FINAL_SCAN discovers an object that was not in the
        # inventory; it must re-enter the persistent retirement flow.
        added_before_scan={3: [(late_key, "VERSION", "late1")]},
    )
    service = _service(_VectorStore(present=True), obj)

    first = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)
    assert first["phase"] == "RUNNING"
    second = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)
    assert second["phase"] == "RUNNING"
    item = state["items"][KB_ID]
    assert item["object_scan_phase"] == "DELETE_DATA"
    late = next(
        row
        for row in state["versions"].values()
        if row["object_key"] == late_key
    )
    assert late["phase"] == "PENDING"

    result = await _process_to_terminal(service)

    assert result["phase"] == "SUCCEEDED"
    assert any(
        call["object_key"] == late_key
        and call["object_version_id"] == "late1"
        for call in obj.delete_calls
    )
    assert obj.versions == []
    assert state["items"][KB_ID]["object_verified_at"] is not None


# ── RETAIN / retention ──────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_retain_with_assets_keeps_source_and_is_unsupported(monkeypatch):
    state = _state(
        fence={
            "state": "CLOSING",
            "close_operation_id": OPERATION_ID,
            "disposition": "RETAIN",
            "retention_ref": "policy/ref",
            "retention_until": None,
        }
    )
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=True)
    obj = _ObjectStore(names=[f"{KB_ID}/doc"])
    service = _service(vector, obj)

    result = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)

    assert result["phase"] == "BLOCKED"
    assert result["reason_code"] == lifecycle_repo.RETENTION_UNSUPPORTED
    assert result["retryable"] is False
    assert vector.drops == []
    assert obj.removes == []
    assert state["items"] == {}


@pytest.mark.asyncio
async def test_retain_empty_inventory_returns_retained(monkeypatch):
    state = _state(
        fence={
            "state": "CLOSING",
            "close_operation_id": OPERATION_ID,
            "disposition": "RETAIN",
            "retention_ref": None,
            "retention_until": None,
        },
        targets=[],
        kbs={},
    )
    _install_fakes(monkeypatch, state)
    service = _service(_VectorStore(present=False), _ObjectStore())

    result = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)

    assert result["phase"] == "SUCCEEDED"
    assert result["effect"] == "RETAINED"
    assert result["retryable"] is False


@pytest.mark.asyncio
async def test_retention_window_blocks_before_any_delete(monkeypatch):
    future = datetime.now(timezone.utc) + timedelta(days=1)
    state = _state()
    state["fence"]["retention_until"] = future
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=True)
    obj = _ObjectStore()
    service = _service(vector, obj)

    result = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)

    assert result["phase"] == "BLOCKED"
    assert result["reason_code"] == lifecycle_repo.RETENTION_PERIOD_ACTIVE
    assert state["items"] == {}
    assert vector.drops == []
    assert obj.removes == []


# ── target resolution ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_inflight_kb_create_blocks_without_catalog_or_collection_delete(
    monkeypatch,
):
    state = _state(
        kbs={KB_ID: _kb_row(vector_store_id=None)},
        works=[
            _work(
                state="RUNNING",
                create_stage="CREATE_DISPATCHING",
                create_outcome="NOT_ATTEMPTED",
            )
        ],
    )
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=False)
    service = _service(vector, _ObjectStore())

    result = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)

    assert result["phase"] == "BLOCKED"
    assert result["reason_code"] == lifecycle_repo.KB_CREATE_IN_PROGRESS
    assert result["retryable"] is True
    item = state["items"][KB_ID]
    assert item["vector_create_outcome"] == "UNKNOWN"
    assert item["catalog_phase"] == "PENDING"
    assert vector.drops == []
    assert "catalog" not in state["events"]


@pytest.mark.asyncio
async def test_legacy_missing_target_present_is_verified_and_disposed(monkeypatch):
    state = _state(kbs={KB_ID: _kb_row(vector_store_id=None)})
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=True)
    obj = _ObjectStore(versions=[_v(f"{KB_ID}/legacy-doc")])
    service = _service(vector, obj)

    result = await _process_to_terminal(service)

    assert result["phase"] == "SUCCEEDED"
    item = state["items"][KB_ID]
    assert item["vector_identity_source"] == "VERIFIED_LEGACY"
    assert item["vector_store_id"] == _vector_store_name(KB_ID)
    assert vector.drops == [_vector_store_name(KB_ID)]
    assert [call["object_key"] for call in obj.delete_calls] == [
        f"{KB_ID}/legacy-doc"
    ]


@pytest.mark.asyncio
async def test_legacy_missing_target_absent_is_not_treated_as_empty(monkeypatch):
    state = _state(kbs={KB_ID: _kb_row(vector_store_id=None)})
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=False)
    service = _service(vector, _ObjectStore())

    result = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)

    assert result["phase"] == "BLOCKED"
    assert result["reason_code"] == disposal_repo.ORIGINAL_TARGET_UNKNOWN
    assert result["retryable"] is True
    item = state["items"][KB_ID]
    assert item["vector_create_outcome"] == "UNKNOWN"
    assert item["vector_identity_source"] is None
    assert vector.drops == []
    assert "catalog" not in state["events"]


@pytest.mark.asyncio
async def test_kb_row_and_kb_create_name_mismatch_is_review(monkeypatch):
    state = _state(
        kbs={KB_ID: _kb_row(vector_store_id="kb_old")},
        works=[_work(collection_name="kb_new")],
    )
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=True)
    service = _service(vector, _ObjectStore())

    result = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)

    assert result["phase"] == "REVIEW"
    assert result["reason_code"] == disposal_repo.ORIGINAL_TARGET_CONFLICT
    assert result["retryable"] is False
    item = state["items"][KB_ID]
    assert item["catalog_phase"] == "PENDING"
    assert vector.drops == []
    assert "catalog" not in state["events"]


@pytest.mark.asyncio
async def test_work_present_target_recovers_missing_vector_store_id(monkeypatch):
    state = _state(
        kbs={KB_ID: _kb_row(vector_store_id=None)},
        works=[_work()],
    )
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=True)
    obj = _ObjectStore(versions=[_v(f"{KB_ID}/doc", "VERSION", "v1")])
    service = _service(vector, obj)

    result = await _process_to_terminal(service)

    assert result["phase"] == "SUCCEEDED"
    item = state["items"][KB_ID]
    assert item["vector_identity_source"] == "KB_CREATE"
    assert item["vector_store_id"] == COLLECTION
    assert vector.drops == [COLLECTION]
    assert [call["object_key"] for call in obj.delete_calls] == [
        f"{KB_ID}/doc"
    ]


@pytest.mark.asyncio
async def test_kb_name_reuse_scopes_cleanup_to_original_kb_id(monkeypatch):
    new_collection = _vector_store_name(NEW_KB_ID)
    state = _state(
        targets=[KB_ID, NEW_KB_ID],
        kbs={
            KB_ID: _kb_row(),
            NEW_KB_ID: _kb_row(
                id=NEW_KB_ID,
                name="kb",
                vector_store_id=new_collection,
            ),
        },
    )
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=True)
    obj = _ObjectStore(
        versions=[
            _v(f"{KB_ID}/old", "VERSION", "v1"),
            _v(f"{NEW_KB_ID}/new", "VERSION", "v2"),
            # Same key text under a different tenant/KB prefix must never be
            # selected by either KB's scope.
            _v("99999999-9999-9999-9999-999999999999/other", "VERSION", "v3"),
        ]
    )
    service = _service(vector, obj)

    result = await _process_to_terminal(service)

    assert result["phase"] == "SUCCEEDED"
    assert set(vector.drops) == {COLLECTION, new_collection}
    assert {
        (call["kb_id"], call["object_key"]) for call in obj.delete_calls
    } == {
        (KB_ID, f"{KB_ID}/old"),
        (NEW_KB_ID, f"{NEW_KB_ID}/new"),
    }
    assert [v["key"] for v in obj.versions] == [
        "99999999-9999-9999-9999-999999999999/other"
    ]
    assert state["items"][KB_ID]["vector_store_id"] == COLLECTION
    assert state["items"][NEW_KB_ID]["vector_store_id"] == new_collection


@pytest.mark.asyncio
async def test_close_operation_mismatch_blocks_before_any_delete(monkeypatch):
    state = _state()
    state["fence"]["close_operation_id"] = str(uuid.uuid4())
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=True)
    obj = _ObjectStore()
    service = _service(vector, obj)

    result = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)

    assert result["phase"] == "BLOCKED"
    assert result["reason_code"] == lifecycle_repo.TENANT_CLOSE_MISMATCH
    assert result["retryable"] is False
    assert state["items"] == {}
    assert "reserve" not in state["events"]
    assert vector.drops == []
    assert obj.removes == []


@pytest.mark.asyncio
async def test_cancelled_original_create_is_none_confirmed(monkeypatch):
    state = _state(
        kbs={KB_ID: _kb_row(vector_store_id=None)},
        works=[
            _work(
                state="DONE",
                create_stage="CANCELLED_BEFORE_CREATE",
                create_outcome="NOT_ATTEMPTED",
            )
        ],
    )
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=False)
    service = _service(vector, _ObjectStore())

    result = await _process_to_terminal(service)

    assert result["phase"] == "SUCCEEDED"
    item = state["items"][KB_ID]
    assert item["vector_identity_source"] == "NONE_CONFIRMED"
    assert item["vector_create_outcome"] == "ABSENT"
    assert vector.drops == []


@pytest.mark.asyncio
async def test_ordinary_intended_target_is_cleared_when_create_cancelled(
    monkeypatch,
):
    existing = _item(
        vector_create_outcome="UNKNOWN",
        vector_identity_source="KB_CREATE",
        catalog_phase="DONE",
        vector_phase="BLOCKED",
        object_phase="BLOCKED",
        last_error="KB_CREATE_RESULT_UNKNOWN",
    )
    state = _state(
        kbs={KB_ID: _kb_row(vector_store_id=None)},
        works=[
            _work(
                state="DONE",
                create_stage="CANCELLED_BEFORE_CREATE",
                create_outcome="NOT_ATTEMPTED",
            )
        ],
        items={KB_ID: existing},
    )
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=False)
    obj = _ObjectStore(versions=[_v(f"{KB_ID}/unuploaded", "VERSION", "v1")])
    service = _service(vector, obj)

    result = await _process_to_terminal(service)

    assert result["phase"] == "SUCCEEDED"
    item = state["items"][KB_ID]
    assert item["vector_store_id"] is None
    assert item["vector_create_outcome"] == "ABSENT"
    assert item["vector_identity_source"] == "NONE_CONFIRMED"
    assert vector.drops == []
    assert [call["object_key"] for call in obj.delete_calls] == [
        f"{KB_ID}/unuploaded"
    ]


# ── ordinary Delete adoption / repeat ───────────────────────────────────────


@pytest.mark.asyncio
async def test_close_adopts_ordinary_delete_item_and_reverifies_external_sides(
    monkeypatch,
):
    existing = _item(
        catalog_phase="DONE",
        vector_phase="DONE",
        object_phase="DONE",
    )
    state = _state(items={KB_ID: existing})
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=True)
    obj = _ObjectStore(versions=[_v(f"{KB_ID}/late-doc", "VERSION", "v1")])
    service = _service(vector, obj)

    result = await _process_to_terminal(service)

    assert result["phase"] == "SUCCEEDED"
    assert state["items"][KB_ID]["tenant_close_command_id"] == COMMAND_ID
    # Ordinary-delete best-effort results are retained in the snapshot but the
    # close re-verifies both external sides after Drain.
    snapshot = state["items"][KB_ID]["source_snapshot"]
    assert snapshot["ordinary_delete_result"]["vector_phase"] == "DONE"
    assert vector.drops == [COLLECTION]
    assert [call["object_key"] for call in obj.delete_calls] == [
        f"{KB_ID}/late-doc"
    ]
    assert "catalog" not in state["events"]


@pytest.mark.asyncio
async def test_repeat_terminal_command_returns_original_without_work(monkeypatch):
    state = _state(
        command=_command(phase="SUCCEEDED", retryable=False),
        targets=[],
        kbs={},
    )
    _install_fakes(monkeypatch, state)
    vector = _VectorStore(present=True)
    obj = _ObjectStore()
    service = _service(vector, obj)

    result = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)

    assert result["phase"] == "SUCCEEDED"
    assert vector.drops == []
    assert obj.removes == []
    assert state["events"] == []


@pytest.mark.asyncio
async def test_drain_not_succeeded_blocks_before_inventory(monkeypatch):
    state = _state(drain_ok=False)
    _install_fakes(monkeypatch, state)
    service = _service(_VectorStore(present=True), _ObjectStore())

    result = await service.process(tenant_id=TENANT_ID, command_id=COMMAND_ID)

    assert result["phase"] == "BLOCKED"
    assert result["reason_code"] == lifecycle_repo.DEPENDENCIES_NOT_DRAINED
    assert state["items"] == {}
    assert "reserve" not in state["events"]


# ── ordinary DeleteKB registration order ────────────────────────────────────


@pytest.mark.asyncio
async def test_ordinary_delete_registers_target_before_catalog_cascade(
    monkeypatch,
):
    events: list[str] = []
    kb_row = _kb_row()

    async def lock(conn, *, tenant_id, scope_key=None):
        return {"state": "OPEN"}

    async def get_kb(conn, *, tenant_id, kb_id):
        return dict(kb_row)

    async def audit(conn, **kwargs):
        return None

    async def reserve(conn, *, tenant_id, kb_row):
        events.append("reserve")
        return {
            "id": str(uuid.uuid4()),
            "vector_store_id": kb_row.get("vector_store_id"),
            "last_error": None,
            "source_snapshot": {},
        }

    async def cascade(conn, *, tenant_id, kb_id):
        events.append("cascade")
        return True

    async def session_ids(conn, *, tenant_id, kb_id):
        return ["session-1"]

    class _Cache:
        async def delete_session(self, *, session_id):
            events.append(f"cache:{session_id}")

    async def mark_catalog(conn, *, tenant_id, kb_id, result_ref=None):
        events.append("catalog_done")
        return {}

    async def replay(conn, *, tenant_id, kb_id):
        return None

    async def mark_vector(
        conn, *, tenant_id, kb_id, checked_at=None, require_no_close=False
    ):
        events.append("vector_done")
        return {}

    async def mark_object(
        conn, *, tenant_id, kb_id, require_no_close=False
    ):
        events.append("object_done")
        return {}

    class _Vector:
        async def drop_collection(self, *, name):
            events.append("drop")
            return True

    class _Object:
        async def remove_objects_by_prefix(self, *, prefix):
            events.append("remove")
            return 0

    monkeypatch.setattr(lifecycle_repo, "lock_tenant_fence", lock)
    monkeypatch.setattr(kb_repo, "get_kb", get_kb)
    monkeypatch.setattr(audit_repo, "insert_audit_in_tx", audit)
    monkeypatch.setattr(
        disposal_repo, "reserve_ordinary_delete_in_tx", reserve
    )
    monkeypatch.setattr(disposal_repo, "list_kb_session_ids", session_ids)
    monkeypatch.setattr(kb_repo, "delete_kb_cascade", cascade)
    monkeypatch.setattr(
        disposal_repo, "mark_catalog_disposed_in_tx", mark_catalog
    )
    monkeypatch.setattr(
        operation_repo, "delete_kb_create_replay_records", replay
    )
    monkeypatch.setattr(
        disposal_repo, "mark_vector_disposed_in_tx", mark_vector
    )
    monkeypatch.setattr(
        disposal_repo, "mark_object_disposed_in_tx", mark_object
    )

    servicer = KBServiceServicer(
        pool=_Pool(),
        vector_store=_Vector(),
        object_store=_Object(),
        session_cache_factory=lambda: _Cache(),
    )
    await servicer._delete_kb(
        kb_pb.DeleteKBRequest(tenant_id=TENANT_ID, kb_id=KB_ID), _Ctx()
    )

    assert events == [
        "reserve",
        "cascade",
        "catalog_done",
        "cache:session-1",
        "drop",
        "vector_done",
        "remove",
        "object_done",
    ]
