"""Persistent KB disposal journal (S3-KB-DATA, tenant-space v1.8.4).

This repository owns ``kb_disposal_items``: one row per KB with the exact
external target identity and the three independent disposal phases
(catalog / vector / object). It is shared by:

  - ordinary foreground ``DeleteKB``: register the target BEFORE the catalog
    cascade, so a later tenant close can finish the external cleanup;
  - ``DisposeTenantKB``: the close worker's durable work list.

All SQL lives here (the repository layer is the only place raw SQL is
allowed). Functions named ``*_in_tx`` do not open a transaction; callers run
them on an existing business/close transaction. External Milvus/RustFS calls
never run in this module.
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any

import asyncpg

from app.core.config import settings

from . import knowledge_base as kb_repo
from . import tenant_lifecycle as lifecycle_repo
from .rls import set_tenant_context

# Stable reason codes surfaced through TenantComponentResult.reason_code.
VECTOR_DISPOSAL_FAILED = "VECTOR_DISPOSAL_FAILED"
OBJECT_DISPOSAL_FAILED = "OBJECT_DISPOSAL_FAILED"
OBJECT_VERSION_RETIREMENT_UNSUPPORTED = "OBJECT_VERSION_RETIREMENT_UNSUPPORTED"
CATALOG_DISPOSAL_FAILED = "CATALOG_DISPOSAL_FAILED"
ORIGINAL_TARGET_UNKNOWN = "ORIGINAL_TARGET_UNKNOWN"
ORIGINAL_TARGET_CONFLICT = "ORIGINAL_TARGET_CONFLICT"
DISPOSAL_INTENT_CONFLICT = "DISPOSAL_INTENT_CONFLICT"

DISPOSAL_PHASES = ("PENDING", "RUNNING", "DONE", "BLOCKED")
VECTOR_IDENTITY_SOURCES = (
    "KB_ROW",
    "KB_CREATE",
    "VERIFIED_LEGACY",
    "NONE_CONFIRMED",
)
VECTOR_CREATE_OUTCOMES = ("PRESENT", "ABSENT", "UNKNOWN")

_ITEM_COLUMNS = """
    tenant_id, kb_id, id, command_id, tenant_close_command_id,
    vector_store_id, vector_backend_ref, vector_identity_source,
    vector_original_work_id, vector_create_outcome, vector_target_checked_at,
    object_prefix, storage_backend_ref, disposition,
    catalog_phase, vector_phase, object_phase, source_snapshot,
    last_error, result_ref, created_at, updated_at
"""


class DisposalConflictError(Exception):
    """An existing disposal row cannot be silently rewritten."""

    reason_code = DISPOSAL_INTENT_CONFLICT


def vector_backend_ref() -> str:
    """Stable Milvus backend identity persisted with a disposal target."""
    addr = (settings.milvus_addr or "").strip()
    return f"milvus:{addr}" if addr else "milvus"


def object_backend_ref() -> str:
    """Stable RustFS backend identity (bucket + endpoint, no credentials)."""
    bucket = (settings.rustfs_bucket or "").strip()
    endpoint = (settings.rustfs_endpoint or "").strip()
    return f"rustfs:{bucket}:{endpoint}"


def _uuid(value: str | uuid.UUID) -> uuid.UUID:
    return value if isinstance(value, uuid.UUID) else uuid.UUID(str(value))


def _dt(value: datetime | str | None) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _jsonb(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return value if isinstance(value, dict) else {}


def _item_row(row: Any) -> dict[str, Any] | None:
    if row is None:
        return None
    result = dict(row)
    result["source_snapshot"] = _jsonb(result.get("source_snapshot"))
    return result


def kb_source_snapshot(kb_row: dict[str, Any]) -> dict[str, Any]:
    """Non-sensitive catalog metadata needed to restore/recover one KB row.

    Deliberately excludes document content, object URLs, tokens and
    credentials. ``source_snapshot`` is written before the catalog cascade.
    """
    keys = (
        "id",
        "tenant_id",
        "name",
        "description",
        "embedding_model",
        "chunk_size",
        "top_k",
        "score_threshold",
        "retrieval_mode",
        "default_inference_service",
        "ocr_enabled",
        "status",
        "vector_store_id",
        "doc_count",
        "created_at",
        "updated_at",
    )
    snapshot = {
        key: str(kb_row[key]) if isinstance(kb_row.get(key), uuid.UUID) else kb_row.get(key)
        for key in keys
        if key in kb_row
    }
    return {"kb": snapshot}


# ── inventory ───────────────────────────────────────────────────────────────


async def list_disposal_target_ids(
    conn: asyncpg.Connection, *, tenant_id: str
) -> list[str]:
    """Every original KB identity the tenant close must consider.

    Union of visible/soft-deleted KB rows, remaining documents, original
    KB_CREATE work (including targets whose KB row is no longer visible),
    presign issues and previously established disposal rows. No other tenant
    or unrelated prefix is consulted.
    """
    await set_tenant_context(conn, tenant_id)
    rows = await conn.fetch(
        """
        SELECT kb_id
          FROM (
                SELECT id AS kb_id
                  FROM knowledge_bases
                 WHERE tenant_id = $1
                UNION
                SELECT kb_id
                  FROM kb_documents
                 WHERE tenant_id = $1
                UNION
                SELECT kb_id
                  FROM kb_tenant_work
                 WHERE tenant_id = $1
                   AND kind = 'KB_CREATE'
                   AND kb_id IS NOT NULL
                UNION
                SELECT kb_id
                  FROM kb_upload_issues
                 WHERE tenant_id = $1
                UNION
                SELECT kb_id
                  FROM kb_disposal_items
                 WHERE tenant_id = $1
               ) identities
         ORDER BY kb_id
        """,
        _uuid(tenant_id),
    )
    return [str(r["kb_id"]) for r in rows]


async def list_disposal_items(
    conn: asyncpg.Connection, *, tenant_id: str, command_id: str | None = None
) -> list[dict[str, Any]]:
    """List persistent disposal rows; optionally only this close command's."""
    await set_tenant_context(conn, tenant_id)
    rows = await conn.fetch(
        f"""
        SELECT {_ITEM_COLUMNS}
          FROM kb_disposal_items
         WHERE tenant_id = $1
           AND ($2::uuid IS NULL
                OR tenant_close_command_id = $2
                OR command_id = $2)
         ORDER BY created_at ASC, kb_id ASC
        """,
        _uuid(tenant_id),
        _uuid(command_id) if command_id else None,
    )
    return [r for row in rows if (r := _item_row(row)) is not None]


async def get_disposal_item(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    for_update: bool = False,
) -> dict[str, Any] | None:
    await set_tenant_context(conn, tenant_id)
    suffix = " FOR UPDATE" if for_update else ""
    row = await conn.fetchrow(
        f"""
        SELECT {_ITEM_COLUMNS}
          FROM kb_disposal_items
         WHERE tenant_id = $1 AND kb_id = $2{suffix}
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
    )
    return _item_row(row)


async def list_kb_session_ids(
    conn: asyncpg.Connection, *, tenant_id: str, kb_id: str
) -> list[str]:
    """Session ids for the KB-owned query cache keys (before the cascade)."""
    await set_tenant_context(conn, tenant_id)
    rows = await conn.fetch(
        """
        SELECT id
          FROM kb_sessions
         WHERE tenant_id = $1 AND kb_id = $2
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
    )
    return [str(r["id"]) for r in rows]


# ── target reservation ──────────────────────────────────────────────────────


async def reserve_kb_disposal_in_tx(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    command_id: str | None,
    tenant_close_command_id: str | None,
    vector_store_id: str | None,
    vector_backend_ref: str | None,
    vector_identity_source: str | None,
    vector_original_work_id: str | None,
    vector_create_outcome: str,
    vector_target_checked_at: datetime | None,
    object_prefix: str,
    storage_backend_ref: str | None,
    disposition: str,
    source_snapshot: dict[str, Any],
    last_error: str | None = None,
) -> dict[str, Any]:
    """Create or idempotently return the one disposal row for a KB.

    The row is the durable external target identity. A repeated ordinary
    Delete or the tenant close reads the original row; a different
    disposition, a different known collection target or a second close
    command raises ``DisposalConflictError`` instead of silently replacing
    the intent. Close adoption of an ordinary-delete row resets the
    vector/object phases so the close worker re-verifies both external sides
    after the tenant's write channels are drained.
    """
    if disposition not in ("RETAIN", "PURGE"):
        raise ValueError(f"invalid disposal disposition: {disposition!r}")
    outcome = str(vector_create_outcome or "UNKNOWN").upper()
    if outcome not in VECTOR_CREATE_OUTCOMES:
        raise ValueError(f"invalid vector_create_outcome: {vector_create_outcome!r}")
    if vector_identity_source is not None and (
        vector_identity_source not in VECTOR_IDENTITY_SOURCES
    ):
        raise ValueError(
            f"invalid vector_identity_source: {vector_identity_source!r}"
        )
    await set_tenant_context(conn, tenant_id)

    inserted = await conn.fetchrow(
        f"""
        INSERT INTO kb_disposal_items
            (tenant_id, kb_id, command_id, tenant_close_command_id,
             vector_store_id, vector_backend_ref, vector_identity_source,
             vector_original_work_id, vector_create_outcome,
             vector_target_checked_at, object_prefix, storage_backend_ref,
             disposition, catalog_phase, vector_phase, object_phase,
             source_snapshot, last_error)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12,
                $13, 'PENDING', 'PENDING', 'PENDING', $14, $15)
        ON CONFLICT (tenant_id, kb_id) DO NOTHING
        RETURNING {_ITEM_COLUMNS}
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
        _uuid(command_id) if command_id else None,
        _uuid(tenant_close_command_id) if tenant_close_command_id else None,
        vector_store_id,
        vector_backend_ref,
        vector_identity_source,
        _uuid(vector_original_work_id) if vector_original_work_id else None,
        outcome,
        vector_target_checked_at,
        object_prefix,
        storage_backend_ref,
        disposition,
        json.dumps(source_snapshot or {}, sort_keys=True, default=str),
        last_error,
    )
    if inserted is not None:
        row = _item_row(inserted)
        assert row is not None
        return row

    existing_row = await conn.fetchrow(
        f"""
        SELECT {_ITEM_COLUMNS}
          FROM kb_disposal_items
         WHERE tenant_id = $1 AND kb_id = $2
         FOR UPDATE
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
    )
    existing = _item_row(existing_row)
    if existing is None:
        raise RuntimeError("kb_disposal_items row missing after ON CONFLICT")

    if str(existing["disposition"]) != disposition:
        raise DisposalConflictError(
            "KB disposal already recorded with a different disposition; "
            "RETAIN and PURGE are never silently exchanged"
        )
    existing_close = (
        str(existing["tenant_close_command_id"])
        if existing.get("tenant_close_command_id")
        else None
    )
    requested_close = str(tenant_close_command_id) if tenant_close_command_id else None
    if existing_close and requested_close and existing_close != requested_close:
        raise DisposalConflictError(
            "KB disposal already associated with a different close command"
        )
    if existing_close is not None and requested_close is None:
        raise DisposalConflictError(
            "KB disposal is already owned by a tenant close; ordinary delete "
            "cannot replace it"
        )

    adopted = existing_close is None and requested_close is not None
    snapshot = dict(existing.get("source_snapshot") or {})
    if adopted:
        snapshot.setdefault(
            "ordinary_delete_result",
            {
                "catalog_phase": existing["catalog_phase"],
                "vector_phase": existing["vector_phase"],
                "object_phase": existing["object_phase"],
                "last_error": existing.get("last_error"),
            },
        )

    old_target = existing.get("vector_store_id") or None
    new_target = vector_store_id or None
    if old_target and new_target and old_target != new_target:
        raise DisposalConflictError(
            "KB disposal already has a different original collection target "
            f"({old_target!r} vs {new_target!r})"
        )
    old_outcome = str(existing.get("vector_create_outcome") or "UNKNOWN")
    old_source = existing.get("vector_identity_source") or None
    old_backend = existing.get("vector_backend_ref") or None
    new_backend = vector_backend_ref or None
    if old_backend and new_backend and old_backend != new_backend:
        raise DisposalConflictError(
            "KB disposal already has a different vector backend reference"
        )
    old_work = (
        str(existing["vector_original_work_id"])
        if existing.get("vector_original_work_id")
        else None
    )
    new_work = str(vector_original_work_id) if vector_original_work_id else None
    if old_work and new_work and old_work != new_work:
        raise DisposalConflictError(
            "KB disposal already has a different original KB_CREATE work"
        )

    keep_target = False
    if old_target is not None:
        if new_target is None and outcome == "ABSENT":
            if old_outcome == "PRESENT":
                raise DisposalConflictError(
                    "a confirmed collection target cannot be rewritten as absent"
                )
            # An old UNKNOWN target was only the intended original name.
            # A converged/cancelled KB_CREATE now proves it was never
            # created: clear it and record NONE_CONFIRMED instead of waiting
            # forever on a collection that must not exist.
            keep_target = False
        else:
            keep_target = True
    if keep_target:
        target = old_target
        target_outcome = old_outcome
        identity_source = old_source
        checked_at = existing.get("vector_target_checked_at")
        # A later positive resolution upgrades an earlier unknown outcome.
        if new_target == old_target and outcome == "PRESENT" and old_outcome != "PRESENT":
            target_outcome = "PRESENT"
            identity_source = vector_identity_source or old_source
            checked_at = vector_target_checked_at or checked_at
    elif new_target is not None:
        target = new_target
        target_outcome = outcome
        identity_source = vector_identity_source
        checked_at = vector_target_checked_at
    else:
        target = None
        checked_at = vector_target_checked_at or existing.get("vector_target_checked_at")
        if old_outcome == "ABSENT" and outcome == "UNKNOWN":
            target_outcome = "ABSENT"
            identity_source = old_source
        elif old_outcome == "UNKNOWN" and outcome == "ABSENT":
            target_outcome = "ABSENT"
            identity_source = vector_identity_source or old_source
        else:
            target_outcome = outcome
            identity_source = vector_identity_source or old_source

    late_target = (
        old_target is None
        and new_target is not None
        and old_outcome == "ABSENT"
    )
    if late_target:
        snapshot.setdefault(
            "late_target",
            {
                "previous_outcome": old_outcome,
                "previous_vector_phase": existing["vector_phase"],
                "observed_target": new_target,
            },
        )

    existing_object_prefix = str(existing.get("object_prefix") or "")
    if existing_object_prefix and existing_object_prefix != object_prefix:
        raise DisposalConflictError(
            "KB disposal already has a different object prefix"
        )

    # Close adoption always re-verifies both external sides: ordinary delete
    # is best-effort and does not wait for signed upload windows/old creates.
    vector_phase = str(existing["vector_phase"])
    object_phase = str(existing["object_phase"])
    last_error = existing.get("last_error")
    if adopted:
        vector_phase = "PENDING"
        object_phase = "PENDING"
        last_error = None
    if late_target:
        vector_phase = "PENDING"
        last_error = None
    if last_error is None and existing.get("last_error") and not adopted:
        # A READY resolution (last_error is None) may clear a previous
        # unresolved marker; an external failure marker survives until the
        # corresponding phase update clears it.
        previous_error = str(existing.get("last_error") or "")
        unresolved_errors = (
            ORIGINAL_TARGET_UNKNOWN,
            "KB_CREATE_IN_PROGRESS",
            "KB_CREATE_RESULT_UNKNOWN",
        )
        if any(code in previous_error for code in unresolved_errors):
            if vector_phase == "BLOCKED":
                vector_phase = "PENDING"
        else:
            last_error = existing.get("last_error")
    if target_outcome == "PRESENT" and vector_phase == "BLOCKED" and not last_error:
        vector_phase = "PENDING"

    update_command_id = (
        existing.get("command_id")
        if adopted
        else (_uuid(command_id) if command_id else existing.get("command_id"))
    )
    row = await conn.fetchrow(
        f"""
        UPDATE kb_disposal_items
           SET command_id = $3,
               tenant_close_command_id = $4,
               vector_store_id = $5,
               vector_backend_ref = $6,
               vector_identity_source = $7,
               vector_original_work_id = $8,
               vector_create_outcome = $9,
               vector_target_checked_at = $10,
               object_prefix = $11,
               storage_backend_ref = $12,
               disposition = $13,
               vector_phase = $14,
               object_phase = $15,
               source_snapshot = $16,
               last_error = $17,
               updated_at = now()
         WHERE tenant_id = $1 AND kb_id = $2
         RETURNING {_ITEM_COLUMNS}
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
        update_command_id,
        _uuid(requested_close) if requested_close else None,
        target,
        new_backend or old_backend,
        identity_source,
        _uuid(new_work or old_work) if (new_work or old_work) else None,
        target_outcome,
        checked_at,
        object_prefix or existing_object_prefix,
        storage_backend_ref or existing.get("storage_backend_ref"),
        disposition,
        vector_phase,
        object_phase,
        json.dumps(snapshot, sort_keys=True, default=str),
        last_error,
    )
    result = _item_row(row)
    assert result is not None
    return result


# ── phase updates ───────────────────────────────────────────────────────────


async def mark_catalog_disposed_in_tx(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    result_ref: str | None = None,
) -> dict[str, Any] | None:
    row = await conn.fetchrow(
        f"""
        UPDATE kb_disposal_items
           SET catalog_phase = 'DONE',
               last_error = NULL,
               result_ref = COALESCE($3, result_ref),
               updated_at = now()
         WHERE tenant_id = $1 AND kb_id = $2
         RETURNING {_ITEM_COLUMNS}
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
        result_ref,
    )
    return _item_row(row)


async def mark_catalog_blocked_in_tx(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    last_error: str,
) -> dict[str, Any] | None:
    row = await conn.fetchrow(
        f"""
        UPDATE kb_disposal_items
           SET catalog_phase = 'BLOCKED',
               last_error = $3,
               updated_at = now()
         WHERE tenant_id = $1 AND kb_id = $2
         RETURNING {_ITEM_COLUMNS}
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
        last_error,
    )
    return _item_row(row)


async def mark_vector_disposed_in_tx(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    checked_at: datetime | None = None,
    require_no_close: bool = False,
) -> dict[str, Any] | None:
    row = await conn.fetchrow(
        f"""
        UPDATE kb_disposal_items
           SET vector_phase = 'DONE',
               vector_target_checked_at = COALESCE($3, now()),
               last_error = NULL,
               updated_at = now()
         WHERE tenant_id = $1 AND kb_id = $2
           AND ($4::boolean IS NOT TRUE OR tenant_close_command_id IS NULL)
         RETURNING {_ITEM_COLUMNS}
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
        checked_at,
        require_no_close,
    )
    return _item_row(row)


async def mark_vector_blocked_in_tx(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    last_error: str,
    checked_at: datetime | None = None,
    require_no_close: bool = False,
) -> dict[str, Any] | None:
    row = await conn.fetchrow(
        f"""
        UPDATE kb_disposal_items
           SET vector_phase = 'BLOCKED',
               vector_target_checked_at = COALESCE($3, vector_target_checked_at),
               last_error = $4,
               updated_at = now()
         WHERE tenant_id = $1 AND kb_id = $2
           AND ($5::boolean IS NOT TRUE OR tenant_close_command_id IS NULL)
         RETURNING {_ITEM_COLUMNS}
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
        checked_at,
        last_error,
        require_no_close,
    )
    return _item_row(row)


async def mark_object_disposed_in_tx(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    require_no_close: bool = False,
) -> dict[str, Any] | None:
    row = await conn.fetchrow(
        f"""
        UPDATE kb_disposal_items
           SET object_phase = 'DONE',
               last_error = NULL,
               updated_at = now()
         WHERE tenant_id = $1 AND kb_id = $2
           AND ($3::boolean IS NOT TRUE OR tenant_close_command_id IS NULL)
         RETURNING {_ITEM_COLUMNS}
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
        require_no_close,
    )
    return _item_row(row)


async def mark_object_blocked_in_tx(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    last_error: str,
    require_no_close: bool = False,
) -> dict[str, Any] | None:
    row = await conn.fetchrow(
        f"""
        UPDATE kb_disposal_items
           SET object_phase = 'BLOCKED',
               last_error = $3,
               updated_at = now()
         WHERE tenant_id = $1 AND kb_id = $2
           AND ($4::boolean IS NOT TRUE OR tenant_close_command_id IS NULL)
         RETURNING {_ITEM_COLUMNS}
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
        last_error,
        require_no_close,
    )
    return _item_row(row)


async def mark_item_review_in_tx(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    last_error: str,
) -> dict[str, Any] | None:
    """Keep the source and stop the item on an identity conflict.

    ``catalog_phase`` is left untouched (normally PENDING) so no cascade has
    run; the vector side is marked BLOCKED to make the review visible in the
    per-KB result.
    """
    row = await conn.fetchrow(
        f"""
        UPDATE kb_disposal_items
           SET vector_phase = 'BLOCKED',
               last_error = $3,
               updated_at = now()
         WHERE tenant_id = $1 AND kb_id = $2
         RETURNING {_ITEM_COLUMNS}
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
        last_error,
    )
    return _item_row(row)


async def mark_item_unresolved_in_tx(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    last_error: str,
) -> dict[str, Any] | None:
    """Keep all data; the target identity is not yet certain."""
    row = await conn.fetchrow(
        f"""
        UPDATE kb_disposal_items
           SET vector_phase = 'BLOCKED',
               last_error = $3,
               updated_at = now()
         WHERE tenant_id = $1 AND kb_id = $2
         RETURNING {_ITEM_COLUMNS}
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
        last_error,
    )
    return _item_row(row)


# ── catalog disposal ────────────────────────────────────────────────────────


async def apply_catalog_disposal(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    vector_store_id: str | None,
    vector_backend_ref: str | None,
    vector_identity_source: str | None,
    vector_original_work_id: str | None,
    vector_create_outcome: str,
    vector_target_checked_at: datetime | None,
    source_snapshot: dict[str, Any],
    result_ref: str | None = None,
) -> list[str]:
    """Persist the target, then run the catalog cascade, in ONE transaction.

    The target/snapshot write deliberately precedes ``delete_kb_cascade``:
    hard-deleting documents/sessions/chunks must never erase the collection
    identity the later vector/object cleanup needs. Returns the KB's session
    ids (read before the cascade) so the caller can clear the KB-owned cache
    keys without FLUSHDB.

    Runs in the caller's existing transaction (no own transaction).
    """
    await set_tenant_context(conn, tenant_id)
    item = await get_disposal_item(
        conn, tenant_id=tenant_id, kb_id=kb_id, for_update=True
    )
    if item is None:
        raise LookupError("kb_disposal_items row not found")

    session_rows = await conn.fetch(
        """
        SELECT id
          FROM kb_sessions
         WHERE tenant_id = $1 AND kb_id = $2
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
    )

    # Save the external target + non-sensitive catalog snapshot BEFORE the
    # hard delete of documents/sessions/chunks.
    await conn.execute(
        """
        UPDATE kb_disposal_items
           SET vector_store_id = $3,
               vector_backend_ref = $4,
               vector_identity_source = $5,
               vector_original_work_id = $6,
               vector_create_outcome = $7,
               vector_target_checked_at = $8,
               source_snapshot = $9,
               catalog_phase = 'RUNNING',
               last_error = NULL,
               updated_at = now()
         WHERE tenant_id = $1 AND kb_id = $2
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
        vector_store_id,
        vector_backend_ref,
        vector_identity_source,
        _uuid(vector_original_work_id) if vector_original_work_id else None,
        vector_create_outcome,
        vector_target_checked_at,
        json.dumps(source_snapshot or {}, sort_keys=True, default=str),
    )

    kb_row = await conn.fetchrow(
        """
        SELECT id
          FROM knowledge_bases
         WHERE tenant_id = $1 AND id = $2
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
    )
    if kb_row is not None:
        await kb_repo.delete_kb_cascade(
            conn, tenant_id=tenant_id, kb_id=kb_id
        )
    else:
        # Normally impossible while the composite FK chain is intact; kept so
        # a corrupted/orphaned catalog cannot hide remaining child rows.
        await _delete_kb_dependents(conn, tenant_id=tenant_id, kb_id=kb_id)

    await conn.execute(
        """
        UPDATE kb_disposal_items
           SET catalog_phase = 'DONE',
               last_error = NULL,
               result_ref = COALESCE($3, result_ref),
               updated_at = now()
         WHERE tenant_id = $1 AND kb_id = $2
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
        result_ref,
    )
    return [str(r["id"]) for r in session_rows]


async def _delete_kb_dependents(
    conn: asyncpg.Connection, *, tenant_id: str, kb_id: str
) -> None:
    await conn.execute(
        """
        DELETE FROM kb_messages
         WHERE tenant_id = $2
           AND session_id IN (SELECT id FROM kb_sessions
                               WHERE kb_id = $1 AND tenant_id = $2)
        """,
        _uuid(kb_id),
        _uuid(tenant_id),
    )
    await conn.execute(
        "DELETE FROM kb_sessions WHERE kb_id = $1 AND tenant_id = $2",
        _uuid(kb_id),
        _uuid(tenant_id),
    )
    await conn.execute(
        "DELETE FROM kb_documents WHERE kb_id = $1 AND tenant_id = $2",
        _uuid(kb_id),
        _uuid(tenant_id),
    )
    await conn.execute(
        "DELETE FROM kb_chunks WHERE kb_id = $1 AND tenant_id = $2",
        _uuid(kb_id),
        _uuid(tenant_id),
    )


# ── observation / result ────────────────────────────────────────────────────


def _phase_set(item: dict[str, Any]) -> set[str]:
    return {str(item.get("catalog_phase")), str(item.get("vector_phase")),
            str(item.get("object_phase"))}


async def observe_disposal(
    conn: asyncpg.Connection, *, tenant_id: str, command_id: str
) -> dict[str, Any]:
    """Summarize one close command's per-KB phases without external calls."""
    items = await list_disposal_items(
        conn, tenant_id=tenant_id, command_id=command_id
    )
    all_done = bool(items) and all(
        str(i.get("catalog_phase")) == "DONE"
        and str(i.get("vector_phase")) == "DONE"
        and str(i.get("object_phase")) == "DONE"
        for i in items
    )
    unresolved = [
        i
        for i in items
        if str(i.get("vector_create_outcome") or "") == "UNKNOWN"
        or not i.get("vector_identity_source")
    ]
    blocked = [
        i
        for i in items
        if "BLOCKED" in _phase_set(i) and i not in unresolved
    ]
    conflicts = [
        i
        for i in items
        if ORIGINAL_TARGET_CONFLICT in str(i.get("last_error") or "")
        or DISPOSAL_INTENT_CONFLICT in str(i.get("last_error") or "")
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


async def get_disposal_result(
    conn: asyncpg.Connection, *, tenant_id: str, command_id: str
) -> dict[str, Any] | None:
    """Pure read: the close command row plus its per-KB result rows."""
    command = await lifecycle_repo.get_command(
        conn, tenant_id=tenant_id, command_id=command_id
    )
    if command is None:
        return None
    items = await list_disposal_items(
        conn, tenant_id=tenant_id, command_id=command_id
    )
    return {"command": command, "items": items}


async def list_active_dispose_commands(
    conn: asyncpg.Connection, *, limit: int = 100
) -> list[dict[str, Any]]:
    """Commands the close worker should advance (retryable non-terminal)."""
    rows = await conn.fetch(
        """
        SELECT command_id, tenant_id, scope, operation_id, action, phase,
               retryable, observed_at
          FROM kb_tenant_commands
         WHERE action = 'DISPOSE'
           AND retryable = TRUE
           AND phase IN ('ACCEPTED', 'RUNNING', 'BLOCKED')
         ORDER BY updated_at ASC
         LIMIT $1
        """,
        limit,
    )
    return [dict(r) for r in rows]


# ── ordinary DeleteKB registration ──────────────────────────────────────────


async def reserve_ordinary_delete_in_tx(
    conn: asyncpg.Connection, *, tenant_id: str, kb_row: dict[str, Any]
) -> dict[str, Any]:
    """Register the ordinary DeleteKB target BEFORE the catalog cascade.

    Ordinary Delete has no lifecycle command id; it records PURGE intent and
    the exact target it can establish from the DB (KB row / original
    KB_CREATE work) so a later tenant close never loses the external identity.
    External cleanup below stays best-effort exactly as before.
    """
    kb_id = str(kb_row["id"])
    kb_vector = str(kb_row.get("vector_store_id") or "").strip() or None
    work = await lifecycle_repo.get_kb_create_work_by_kb_id(
        conn, tenant_id=tenant_id, kb_id=kb_id
    )
    work_collection = (
        str(work.get("collection_name") or "").strip()
        if work is not None
        else None
    )
    work_collection = work_collection or None
    work_id = str(work["work_id"]) if work is not None else None
    target: str | None = None
    identity_source: str | None = None
    outcome = "UNKNOWN"
    last_error: str | None = None

    if work is not None:
        state = str(work.get("state") or "")
        stage = str(work.get("create_stage") or "")
        work_outcome = str(work.get("create_outcome") or "")
        if kb_vector and work_collection and kb_vector != work_collection:
            target = kb_vector
            outcome = "UNKNOWN"
            last_error = ORIGINAL_TARGET_CONFLICT
        elif state == "DONE" and work_outcome == "PRESENT":
            target = work_collection or kb_vector
            outcome = "PRESENT" if target else "UNKNOWN"
            identity_source = "KB_ROW" if kb_vector else "KB_CREATE"
        elif state == "DONE" and (
            work_outcome == "ABSENT" or stage == "CANCELLED_BEFORE_CREATE"
        ):
            if kb_vector:
                target = kb_vector
                outcome = "UNKNOWN"
                last_error = ORIGINAL_TARGET_CONFLICT
            else:
                target = None
                outcome = "ABSENT"
                identity_source = "NONE_CONFIRMED"
        else:
            # In-flight / unknown original create. Persist the intended
            # deterministic target (so the close worker can recover it) but
            # never declare it absent.
            target = work_collection or kb_vector
            outcome = "UNKNOWN"
            identity_source = "KB_CREATE" if work_collection else None
            last_error = (
                "KB_CREATE_RESULT_UNKNOWN"
                if state == "UNKNOWN" or work_outcome == "UNKNOWN"
                else "KB_CREATE_IN_PROGRESS"
            )
    elif kb_vector:
        target = kb_vector
        outcome = "PRESENT"
        identity_source = "KB_ROW"
    else:
        # Historical KB with no persisted target and no KB_CREATE journal.
        # The close worker resolves this by the deterministic name; do not
        # pretend it is an empty collection here.
        target = None
        outcome = "UNKNOWN"
        identity_source = None
        last_error = ORIGINAL_TARGET_UNKNOWN

    return await reserve_kb_disposal_in_tx(
        conn,
        tenant_id=tenant_id,
        kb_id=kb_id,
        command_id=None,
        tenant_close_command_id=None,
        vector_store_id=target,
        vector_backend_ref=vector_backend_ref(),
        vector_identity_source=identity_source,
        vector_original_work_id=work_id,
        vector_create_outcome=outcome,
        vector_target_checked_at=datetime.now(timezone.utc) if target else None,
        object_prefix=f"{kb_id}/",
        storage_backend_ref=object_backend_ref(),
        disposition="PURGE",
        source_snapshot=kb_source_snapshot(kb_row),
        last_error=last_error,
    )
