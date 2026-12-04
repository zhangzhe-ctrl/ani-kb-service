"""Tenant lifecycle repository for KB asset stop-write/disposition control.

S3-KB-CONTROL (tenant-space v1.8.4). All functions here either run inside the
caller's existing business transaction (``*_in_tx``) or are read-only gate
queries. The fence row is the single serialization point: every new KB
acceptance locks ``(tenant_id, scope_key)`` first, so FenceTenantKB and a new
acceptance cannot interleave.

No URL/token/credential is stored in this module. ``request_payload`` keeps the
immutable lifecycle command snapshot (the proto command has no credentials).
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any

import asyncpg

from app.core.config import settings
from .rls import set_tenant_context

# Trusted governance actor used by Gov -> owner lifecycle calls (the same
# convention as the existing Res tenant-space client).
TRUSTED_TENANT_ACTOR = "governance:tenant-space"
KB_COMPONENT_CODE = "KB_ASSETS"

TENANT_CLOSING = "TENANT_CLOSING"
TENANT_CLOSED = "TENANT_CLOSED"
TENANT_NOT_FENCED = "TENANT_NOT_FENCED"
TENANT_CLOSE_MISMATCH = "TENANT_CLOSE_MISMATCH"
DISPOSITION_MISMATCH = "DISPOSITION_MISMATCH"
COMMAND_FINGERPRINT_MISMATCH = "COMMAND_FINGERPRINT_MISMATCH"
SCOPE_KEY_MISMATCH = "SCOPE_KEY_MISMATCH"
RETENTION_UNSUPPORTED = "RETENTION_UNSUPPORTED"
UPLOADS_NOT_QUIESCED = "UPLOADS_NOT_QUIESCED"
ORIGINAL_TARGET_UNKNOWN = "ORIGINAL_TARGET_UNKNOWN"
KB_CREATE_IN_PROGRESS = "KB_CREATE_IN_PROGRESS"
KB_CREATE_RESULT_UNKNOWN = "KB_CREATE_RESULT_UNKNOWN"
DEPENDENCIES_NOT_DRAINED = "DEPENDENCIES_NOT_DRAINED"
RETENTION_PERIOD_ACTIVE = "RETENTION_PERIOD_ACTIVE"

DEFAULT_WORK_LEASE_SECONDS = 30 * 60


def command_is_terminal(command: dict[str, Any]) -> bool:
    """True when a lifecycle command must keep returning its original result.

    SUCCEEDED/REVIEW/TERMINATED/CANCELLED are final by protocol. A BLOCKED
    row is final only when it is non-retryable (capability unsupported, e.g.
    RETENTION_UNSUPPORTED); external failures stay retryable for the close
    worker.
    """
    phase = str(command.get("phase") or "")
    if phase in ("SUCCEEDED", "REVIEW", "TERMINATED", "CANCELLED"):
        return True
    return phase == "BLOCKED" and not bool(command.get("retryable"))


_FENCE_COLUMNS = """
    tenant_id, scope_key, state, close_operation_id, disposition,
    retention_ref, retention_until, fenced_at, updated_at
"""
_COMMAND_COLUMNS = """
    command_id, tenant_id, scope, operation_id, action, input_fingerprint,
    request_payload, phase, owner_phase, effect, reason_code, reason_message,
    retryable, result_ref, cursor, observed_at, updated_at
"""
_WORK_COLUMNS = """
    work_id, tenant_id, kind, original_id, owner_id, epoch, state,
    close_command_id, lease_until, result, kb_id, original_operation_id,
    idempotency_key, request_fingerprint, vector_backend_ref, collection_name,
    create_stage, dimension, create_attempt_count, create_outcome, observed_at,
    updated_at
"""


class TenantLifecycleError(Exception):
    """Base class for lifecycle gate/command failures."""

    reason_code = "TENANT_LIFECYCLE_ERROR"


class TenantClosingError(TenantLifecycleError):
    reason_code = TENANT_CLOSING


class TenantClosedError(TenantLifecycleError):
    reason_code = TENANT_CLOSED


class TenantNotFencedError(TenantLifecycleError):
    reason_code = TENANT_NOT_FENCED


class TenantCloseMismatchError(TenantLifecycleError):
    reason_code = TENANT_CLOSE_MISMATCH


class DispositionMismatchError(TenantLifecycleError):
    reason_code = DISPOSITION_MISMATCH


class CommandFingerprintMismatchError(TenantLifecycleError):
    reason_code = COMMAND_FINGERPRINT_MISMATCH


class ScopeKeyMismatchError(TenantLifecycleError):
    reason_code = SCOPE_KEY_MISMATCH


def tenant_scope_key() -> str:
    """Return the deployment's stable KB lifecycle scope key.

    Gov's close-owners.json must use the same ``scope_key`` for the ``kb``
    owner. Keeping the value in the owner config makes Fence and every new KB
    acceptance lock the same row.
    """
    return settings.kb_tenant_scope_key


def _uuid(value: str | uuid.UUID) -> uuid.UUID:
    return value if isinstance(value, uuid.UUID) else uuid.UUID(str(value))


def _jsonb(value: Any) -> Any:
    """Normalize a JSONB value returned by asyncpg (str or already-parsed)."""
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (TypeError, ValueError):
            return {}
    return value if value is not None else {}


def _dt(value: datetime | str | None) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _same_dt(left: datetime | None, right: datetime | None) -> bool:
    left_utc = _dt(left)
    right_utc = _dt(right)
    if left_utc is None or right_utc is None:
        return left_utc is right_utc
    return left_utc == right_utc


def _command_row(row: Any) -> dict[str, Any] | None:
    if row is None:
        return None
    result = dict(row)
    result["request_payload"] = _jsonb(result.get("request_payload"))
    return result


def _work_row(row: Any) -> dict[str, Any] | None:
    if row is None:
        return None
    result = dict(row)
    result["result"] = _jsonb(result.get("result"))
    return result


# ── fence / command ─────────────────────────────────────────────────────────


async def lock_tenant_fence(
    conn: asyncpg.Connection, *, tenant_id: str, scope_key: str | None = None
) -> dict[str, Any]:
    """Create-if-absent then SELECT ... FOR UPDATE the tenant/scope fence.

    Called first in every new-acceptance transaction. The INSERT ON CONFLICT
    makes concurrent first-writers serialize on the same row; the SELECT FOR
    UPDATE then gives the caller the current state.
    """
    scope = scope_key or tenant_scope_key()
    await set_tenant_context(conn, tenant_id)
    await conn.execute(
        """
        INSERT INTO kb_tenant_fences (tenant_id, scope_key, state)
        VALUES ($1, $2, 'OPEN')
        ON CONFLICT (tenant_id, scope_key) DO NOTHING
        """,
        _uuid(tenant_id),
        scope,
    )
    row = await conn.fetchrow(
        f"""
        SELECT {_FENCE_COLUMNS}
          FROM kb_tenant_fences
         WHERE tenant_id = $1 AND scope_key = $2
         FOR UPDATE
        """,
        _uuid(tenant_id),
        scope,
    )
    if row is None:
        raise RuntimeError("tenant fence row missing after INSERT ON CONFLICT")
    return dict(row)


async def get_tenant_fence(
    conn: asyncpg.Connection, *, tenant_id: str, scope_key: str | None = None
) -> dict[str, Any] | None:
    scope = scope_key or tenant_scope_key()
    await set_tenant_context(conn, tenant_id)
    row = await conn.fetchrow(
        f"""
        SELECT {_FENCE_COLUMNS}
          FROM kb_tenant_fences
         WHERE tenant_id = $1 AND scope_key = $2
        """,
        _uuid(tenant_id),
        scope,
    )
    return dict(row) if row else None


async def get_tenant_fence_any_scope(
    conn: asyncpg.Connection, *, tenant_id: str
) -> dict[str, Any] | None:
    await set_tenant_context(conn, tenant_id)
    row = await conn.fetchrow(
        f"""
        SELECT {_FENCE_COLUMNS}
          FROM kb_tenant_fences
         WHERE tenant_id = $1
         ORDER BY updated_at DESC
         LIMIT 1
        """,
        _uuid(tenant_id),
    )
    return dict(row) if row else None


async def get_fence_states(
    conn: asyncpg.Connection, *, tenant_ids: list[str], scope_key: str | None = None
) -> dict[str, str]:
    """Return {tenant_uuid_str: state} for the dispatcher's closure check."""
    if not tenant_ids:
        return {}
    scope = scope_key or tenant_scope_key()
    rows = await conn.fetch(
        """
        SELECT tenant_id, state
          FROM kb_tenant_fences
         WHERE tenant_id = ANY($1::uuid[])
           AND scope_key = $2
        """,
        [_uuid(t) for t in tenant_ids],
        scope,
    )
    return {
        str(r["tenant_id"]): str(r["state"])
        for r in rows
        if r.get("tenant_id") is not None
    }


async def accept_command_in_tx(
    conn: asyncpg.Connection,
    *,
    command: dict[str, Any],
    action: str,
) -> dict[str, Any]:
    """Persist or replay one lifecycle command and enforce fence semantics.

    ``command`` is the normalized internal snapshot:
      command_id, tenant_id, scope_key, operation_id, component_code,
      input_fingerprint (bytes), request_payload (dict), disposition,
      retention_ref, retention_until (datetime|None).

    Same command_id with the same identity returns the existing row; any
    different tenant/action/scope/operation/fingerprint raises
    CommandFingerprintMismatchError (never leaks another tenant's result).
    """
    tenant_id = str(command["tenant_id"])
    command_id = _uuid(command["command_id"])
    scope = str(command["scope_key"])
    operation_id = _uuid(command["operation_id"])
    fingerprint = bytes(command["input_fingerprint"])
    payload = command.get("request_payload") or {}

    existing = await conn.fetchrow(
        f"""
        SELECT {_COMMAND_COLUMNS}
          FROM kb_tenant_commands
         WHERE command_id = $1
         FOR UPDATE
        """,
        command_id,
    )
    if existing is not None:
        row = _command_row(existing)
        assert row is not None
        if (
            str(row["tenant_id"]) != tenant_id
            or str(row["action"]) != action
            or str(row["scope"]) != scope
            or str(row["operation_id"]) != str(operation_id)
            or bytes(row["input_fingerprint"]) != fingerprint
        ):
            raise CommandFingerprintMismatchError(
                "command_id already exists with a different request identity"
            )
        return row

    await set_tenant_context(conn, tenant_id)
    if action == "FENCE":
        # Fence is the first lifecycle command for an empty tenant: it must
        # create the CLOSING fence (INSERT ON CONFLICT + FOR UPDATE) so a late
        # KB acceptance cannot slip through. Drain/Dispose require this row to
        # already exist.
        fence = await lock_tenant_fence(
            conn, tenant_id=tenant_id, scope_key=scope
        )
    else:
        fence = await conn.fetchrow(
            f"""
            SELECT {_FENCE_COLUMNS}
              FROM kb_tenant_fences
             WHERE tenant_id = $1 AND scope_key = $2
             FOR UPDATE
            """,
            _uuid(tenant_id),
            scope,
        )
        if fence is None:
            raise TenantNotFencedError("tenant fence row does not exist")

    disposition = command.get("disposition")
    retention_ref = command.get("retention_ref")
    retention_until = command.get("retention_until")

    if action == "FENCE":
        if disposition not in ("RETAIN", "PURGE"):
            raise DispositionMismatchError(
                "FenceTenantKB requires RETAIN or PURGE disposition"
            )
        fence_state = str(fence["state"])
        if fence_state == "OPEN":
            await conn.execute(
                """
                UPDATE kb_tenant_fences
                   SET state = 'CLOSING',
                       close_operation_id = $3,
                       disposition = $4,
                       retention_ref = $5,
                       retention_until = $6,
                       fenced_at = now(),
                       updated_at = now()
                 WHERE tenant_id = $1 AND scope_key = $2 AND state = 'OPEN'
                """,
                _uuid(tenant_id),
                scope,
                operation_id,
                disposition,
                retention_ref,
                retention_until,
            )
        elif fence_state == "CLOSING":
            if str(fence["close_operation_id"]) != str(operation_id):
                raise TenantCloseMismatchError(
                    "tenant is already fenced by a different close operation"
                )
            if str(fence["disposition"]) != disposition:
                raise DispositionMismatchError(
                    "disposition differs from the frozen Fence disposition"
                )
            if (fence.get("retention_ref") or None) != (retention_ref or None):
                raise DispositionMismatchError(
                    "retention_ref differs from the frozen Fence policy"
                )
            if not _same_dt(fence.get("retention_until"), retention_until):
                raise DispositionMismatchError(
                    "retention_until differs from the frozen Fence policy"
                )
        else:  # CLOSED
            raise TenantClosedError("tenant is already closed")
    elif action in ("DRAIN", "DISPOSE"):
        fence_state = str(fence["state"])
        if fence_state == "OPEN":
            raise TenantNotFencedError(
                f"{action} requires a CLOSING tenant fence"
            )
        if fence_state == "CLOSED":
            raise TenantClosedError("tenant is already closed")
        if str(fence["close_operation_id"]) != str(operation_id):
            raise TenantCloseMismatchError(
                "command operation_id does not match the frozen close operation"
            )
        if disposition not in ("RETAIN", "PURGE") or (
            str(fence["disposition"]) != disposition
        ):
            raise DispositionMismatchError(
                "disposition differs from the frozen Fence disposition"
            )
        if (fence.get("retention_ref") or None) != (retention_ref or None):
            raise DispositionMismatchError(
                "retention_ref differs from the frozen Fence policy"
            )
        if not _same_dt(fence.get("retention_until"), retention_until):
            raise DispositionMismatchError(
                "retention_until differs from the frozen Fence policy"
            )
    else:
        raise ValueError(f"unsupported lifecycle action: {action!r}")

    try:
        row = await conn.fetchrow(
            f"""
            INSERT INTO kb_tenant_commands
                (command_id, tenant_id, scope, operation_id, action,
                 input_fingerprint, request_payload, phase, retryable,
                 observed_at, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, 'ACCEPTED', TRUE, now(), now())
            RETURNING {_COMMAND_COLUMNS}
            """,
            command_id,
            _uuid(tenant_id),
            scope,
            operation_id,
            action,
            fingerprint,
            json.dumps(payload, sort_keys=True, default=str),
        )
    except asyncpg.UniqueViolationError:
        existing = await conn.fetchrow(
            f"""
            SELECT {_COMMAND_COLUMNS}
              FROM kb_tenant_commands
             WHERE command_id = $1
             FOR UPDATE
            """,
            command_id,
        )
        row = existing
        if row is None:
            raise
        stored = _command_row(row)
        assert stored is not None
        if (
            str(stored["tenant_id"]) != tenant_id
            or str(stored["action"]) != action
            or str(stored["scope"]) != scope
            or str(stored["operation_id"]) != str(operation_id)
            or bytes(stored["input_fingerprint"]) != fingerprint
        ):
            raise CommandFingerprintMismatchError(
                "command_id already exists with a different request identity"
            )
        return stored
    result = _command_row(row)
    assert result is not None
    return result


async def update_command_result_in_tx(
    conn: asyncpg.Connection,
    *,
    command_id: str,
    phase: str,
    effect: str | None = None,
    owner_phase: str | None = None,
    reason_code: str = "",
    reason_message: str = "",
    retryable: bool = True,
    result_ref: str | None = None,
) -> dict[str, Any] | None:
    row = await conn.fetchrow(
        f"""
        UPDATE kb_tenant_commands
           SET phase = $2,
               effect = $3,
               owner_phase = $4,
               reason_code = $5,
               reason_message = $6,
               retryable = $7,
               result_ref = $8,
               observed_at = now(),
               updated_at = now()
         WHERE command_id = $1
         RETURNING {_COMMAND_COLUMNS}
        """,
        _uuid(command_id),
        phase,
        effect,
        owner_phase,
        reason_code,
        reason_message,
        retryable,
        result_ref,
    )
    return _command_row(row)


async def get_command(
    conn: asyncpg.Connection, *, tenant_id: str, command_id: str
) -> dict[str, Any] | None:
    """Tenant-scoped command read (GetComponentCommand is pure read)."""
    await set_tenant_context(conn, tenant_id)
    row = await conn.fetchrow(
        f"""
        SELECT {_COMMAND_COLUMNS}
          FROM kb_tenant_commands
         WHERE command_id = $1 AND tenant_id = $2
        """,
        _uuid(command_id),
        _uuid(tenant_id),
    )
    return _command_row(row)


async def list_active_drain_commands(
    conn: asyncpg.Connection, *, limit: int = 100
) -> list[dict[str, Any]]:
    rows = await conn.fetch(
        f"""
        SELECT {_COMMAND_COLUMNS}
          FROM kb_tenant_commands
         WHERE action = 'DRAIN'
           AND retryable = TRUE
           AND phase IN ('ACCEPTED', 'RUNNING', 'BLOCKED')
         ORDER BY updated_at ASC
         LIMIT $1
        """,
        limit,
    )
    return [r for row in rows if (r := _command_row(row)) is not None]


async def has_succeeded_drain(
    conn: asyncpg.Connection, *, tenant_id: str, scope_key: str, operation_id: str
) -> bool:
    row = await conn.fetchval(
        """
        SELECT 1
          FROM kb_tenant_commands
         WHERE tenant_id = $1
           AND scope = $2
           AND operation_id = $3
           AND action = 'DRAIN'
           AND phase = 'SUCCEEDED'
           AND effect = 'DRAINED'
         LIMIT 1
        """,
        _uuid(tenant_id),
        scope_key,
        _uuid(operation_id),
    )
    return row is not None


# ── upload issues ───────────────────────────────────────────────────────────


async def reserve_upload_issue_in_tx(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    doc_id: str,
    key: str,
    expires_at: datetime,
) -> dict[str, Any]:
    """Register a presign issuance before the URL is generated/returned."""
    await set_tenant_context(conn, tenant_id)
    row = await conn.fetchrow(
        """
        INSERT INTO kb_upload_issues
            (tenant_id, kb_id, doc_id, object_key, issued_at, expires_at, state)
        VALUES ($1, $2, $3, $4, now(), $5, 'RESERVED')
        RETURNING issue_id, tenant_id, kb_id, doc_id, object_key,
                  issued_at, expires_at, state
        """,
        _uuid(tenant_id),
        _uuid(kb_id),
        _uuid(doc_id),
        key,
        expires_at,
    )
    return dict(row)


async def mark_upload_issue_in_tx(
    conn: asyncpg.Connection,
    *,
    issue_id: str,
    state: str,
    expires_at: datetime | None = None,
) -> dict[str, Any] | None:
    if state not in ("RESERVED", "ISSUED", "UNKNOWN", "QUIESCED"):
        raise ValueError(f"invalid upload issue state: {state!r}")
    if expires_at is None:
        row = await conn.fetchrow(
            """
            UPDATE kb_upload_issues
               SET state = $2
             WHERE issue_id = $1
             RETURNING issue_id, tenant_id, kb_id, doc_id, object_key,
                       issued_at, expires_at, state
            """,
            _uuid(issue_id),
            state,
        )
    else:
        row = await conn.fetchrow(
            """
            UPDATE kb_upload_issues
               SET state = $2, expires_at = $3
             WHERE issue_id = $1
             RETURNING issue_id, tenant_id, kb_id, doc_id, object_key,
                       issued_at, expires_at, state
            """,
            _uuid(issue_id),
            state,
            expires_at,
        )
    return dict(row) if row else None


async def list_pending_upload_issues(
    conn: asyncpg.Connection, *, tenant_id: str
) -> list[dict[str, Any]]:
    await set_tenant_context(conn, tenant_id)
    rows = await conn.fetch(
        """
        SELECT issue_id, tenant_id, kb_id, doc_id, object_key,
               issued_at, expires_at, state
          FROM kb_upload_issues
         WHERE tenant_id = $1 AND state <> 'QUIESCED'
         ORDER BY expires_at ASC
        """,
        _uuid(tenant_id),
    )
    return [dict(r) for r in rows]


async def quiesce_expired_upload_issues_in_tx(
    conn: asyncpg.Connection, *, tenant_id: str, now: datetime | None = None
) -> int:
    """Mark all already-expired issued windows QUIESCED (after the wait)."""
    await set_tenant_context(conn, tenant_id)
    instant = now or datetime.now(timezone.utc)
    result = await conn.execute(
        """
        UPDATE kb_upload_issues
           SET state = 'QUIESCED'
         WHERE tenant_id = $1
           AND state <> 'QUIESCED'
           AND expires_at <= $2
        """,
        _uuid(tenant_id),
        instant,
    )
    try:
        return int(result.split()[-1])
    except (IndexError, ValueError):
        return 0


# ── tenant work ─────────────────────────────────────────────────────────────


async def claim_tenant_work_in_tx(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    work_kind: str,
    original_id: str,
    owner_id: str,
    epoch: int,
    allow_closing_takeover: bool = False,
) -> dict[str, Any]:
    """Register (or re-claim on redelivery) one unit of real work.

    Returns the work row plus ``_outcome``:
      - claimed: a fresh row (or an idempotent same-owner callback)
      - claimed_takeover: a redelivery took over a stale ACCEPTED/RUNNING row
      - closing_takeover: only with ``allow_closing_takeover`` (PARSE/
        REBUILD redelivery): the work was accepted before a Fence and this
        delivery owns the closing close-out (no re-execution)
      - already_done: the work already finished; do not run it again
      - closing: the tenant/work is closing; do not start new execution
      - in_flight: another live worker owns the row
      - unknown: the prior external result is unknown; Drain must resolve it
    """
    await set_tenant_context(conn, tenant_id)
    fence = await lock_tenant_fence(
        conn, tenant_id=tenant_id, scope_key=tenant_scope_key()
    )
    if str(fence.get("state")) != "OPEN":
        if not allow_closing_takeover:
            # Callers without a closing close-out (QUERY, KB_CREATE, new
            # work) must keep refusing execution under a closed tenant.
            return {
                "work_id": None,
                "tenant_id": tenant_id,
                "kind": work_kind,
                "original_id": original_id,
                "state": str(fence.get("state")),
                "_outcome": "closing",
            }
        existing = await conn.fetchrow(
            f"""
            SELECT {_WORK_COLUMNS}
              FROM kb_tenant_work
             WHERE tenant_id = $1 AND kind = $2 AND original_id = $3
             FOR UPDATE
            """,
            _uuid(tenant_id),
            work_kind,
            original_id,
        )
        work = _work_row(existing)
        if work is None:
            # Never accepted: keep refusing new work under a closed tenant.
            return {
                "work_id": None,
                "tenant_id": tenant_id,
                "kind": work_kind,
                "original_id": original_id,
                "state": str(fence.get("state")),
                "_outcome": "closing",
            }
        state = str(work["state"])
        if state == "DONE":
            work["_outcome"] = "already_done"
            return work
        if state == "UNKNOWN":
            work["_outcome"] = "unknown"
            return work
        # The work was accepted before the Fence. The original delivery is
        # gone (JetStream redelivery is the only remaining finisher), so
        # this delivery takes over the close-out. The epoch bump fences the
        # previous owner's finish; state stays CLOSING so the consumer
        # persists the tenant-closing terminal result instead of re-running.
        new_epoch = int(work.get("epoch") or 0) + 1
        row = await conn.fetchrow(
            f"""
            UPDATE kb_tenant_work
               SET owner_id = $2,
                   epoch = $3,
                   state = 'CLOSING',
                   lease_until = NULL,
                   updated_at = now()
             WHERE work_id = $1
             RETURNING {_WORK_COLUMNS}
            """,
            work["work_id"],
            owner_id,
            new_epoch,
        )
        taken = _work_row(row)
        assert taken is not None
        taken["_outcome"] = "closing_takeover"
        return taken
    row = await conn.fetchrow(
        f"""
        INSERT INTO kb_tenant_work
            (tenant_id, kind, original_id, owner_id, epoch, state, lease_until)
        VALUES ($1, $2, $3, $4, $5, 'RUNNING',
                now() + ($6::bigint * interval '1 second'))
        ON CONFLICT (tenant_id, kind, original_id) DO NOTHING
        RETURNING {_WORK_COLUMNS}
        """,
        _uuid(tenant_id),
        work_kind,
        original_id,
        owner_id,
        epoch,
        DEFAULT_WORK_LEASE_SECONDS,
    )
    if row is not None:
        result = _work_row(row)
        assert result is not None
        result["_outcome"] = "claimed"
        return result

    existing = await conn.fetchrow(
        f"""
        SELECT {_WORK_COLUMNS}
          FROM kb_tenant_work
         WHERE tenant_id = $1 AND kind = $2 AND original_id = $3
         FOR UPDATE
        """,
        _uuid(tenant_id),
        work_kind,
        original_id,
    )
    work = _work_row(existing)
    if work is None:
        raise RuntimeError("tenant work row missing after conflict")
    state = str(work["state"])
    if state == "DONE":
        work["_outcome"] = "already_done"
        return work
    if state == "UNKNOWN":
        work["_outcome"] = "unknown"
        return work
    if state == "CLOSING":
        work["_outcome"] = "closing"
        return work
    if str(work.get("owner_id") or "") == owner_id and int(work["epoch"]) == epoch:
        await conn.execute(
            """
            UPDATE kb_tenant_work
               SET lease_until = now() + ($2::bigint * interval '1 second'),
                   updated_at = now()
             WHERE work_id = $1
            """,
            work["work_id"],
            DEFAULT_WORK_LEASE_SECONDS,
        )
        work["_outcome"] = "claimed"
        return work
    lease_until = _dt(work.get("lease_until"))
    if lease_until is not None and lease_until > datetime.now(timezone.utc):
        work["_outcome"] = "in_flight"
        return work

    # JetStream redelivery is the takeover signal for a crashed worker. Bump
    # the epoch so the old worker's finish_tenant_work_in_tx cannot overwrite
    # the new owner's result. No lease expiry is used to claim an external
    # write stopped; the old owner's eventual SQL write is simply fenced.
    new_epoch = int(work["epoch"]) + 1
    row = await conn.fetchrow(
        f"""
        UPDATE kb_tenant_work
           SET owner_id = $2,
               epoch = $3,
               state = 'RUNNING',
               lease_until = now() + ($4::bigint * interval '1 second'),
               updated_at = now()
         WHERE work_id = $1
         RETURNING {_WORK_COLUMNS}
        """,
        work["work_id"],
        owner_id,
        new_epoch,
        DEFAULT_WORK_LEASE_SECONDS,
    )
    taken = _work_row(row)
    assert taken is not None
    taken["_outcome"] = "claimed_takeover"
    return taken


async def request_tenant_work_close_in_tx(
    conn: asyncpg.Connection, *, command_id: str
) -> int:
    """Mark every currently accepted/running work item CLOSING for a Fence."""
    command = await conn.fetchrow(
        """
        SELECT tenant_id FROM kb_tenant_commands WHERE command_id = $1
        """,
        _uuid(command_id),
    )
    if command is None:
        raise TenantNotFencedError("fence command does not exist")
    tenant_id = command["tenant_id"]
    result = await conn.execute(
        """
        UPDATE kb_tenant_work
           SET state = 'CLOSING',
               close_command_id = $1,
               updated_at = now()
         WHERE tenant_id = $2
           AND state IN ('ACCEPTED', 'RUNNING')
           AND (close_command_id IS NULL OR close_command_id = $1)
        """,
        _uuid(command_id),
        tenant_id,
    )
    try:
        return int(result.split()[-1])
    except (IndexError, ValueError):
        return 0


async def finish_tenant_work_in_tx(
    conn: asyncpg.Connection,
    *,
    work_id: str,
    owner_id: str,
    epoch: int,
    result: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """Close work only for its current owner/epoch (stale workers no-op)."""
    row = await conn.fetchrow(
        f"""
        UPDATE kb_tenant_work
           SET state = 'DONE',
               result = $4,
               lease_until = NULL,
               updated_at = now()
         WHERE work_id = $1
           AND owner_id = $2
           AND epoch = $3
           AND state IN ('ACCEPTED', 'RUNNING', 'CLOSING', 'DONE')
         RETURNING {_WORK_COLUMNS}
        """,
        _uuid(work_id),
        owner_id,
        epoch,
        json.dumps(result or {}, sort_keys=True, default=str),
    )
    return _work_row(row)


async def get_tenant_work(
    conn: asyncpg.Connection, *, work_id: str
) -> dict[str, Any] | None:
    row = await conn.fetchrow(
        f"""
        SELECT {_WORK_COLUMNS}
          FROM kb_tenant_work
         WHERE work_id = $1
        """,
        _uuid(work_id),
    )
    return _work_row(row)


async def get_kb_create_work_by_kb_id(
    conn: asyncpg.Connection, *, tenant_id: str, kb_id: str
) -> dict[str, Any] | None:
    await set_tenant_context(conn, tenant_id)
    row = await conn.fetchrow(
        f"""
        SELECT {_WORK_COLUMNS}
          FROM kb_tenant_work
         WHERE tenant_id = $1 AND kind = 'KB_CREATE' AND original_id = $2
        """,
        _uuid(tenant_id),
        str(kb_id),
    )
    return _work_row(row)


async def list_tenant_work(
    conn: asyncpg.Connection, *, tenant_id: str
) -> list[dict[str, Any]]:
    await set_tenant_context(conn, tenant_id)
    rows = await conn.fetch(
        f"""
        SELECT {_WORK_COLUMNS}
          FROM kb_tenant_work
         WHERE tenant_id = $1
         ORDER BY updated_at ASC
        """,
        _uuid(tenant_id),
    )
    return [r for row in rows if (r := _work_row(row)) is not None]


# ── KB_CREATE target registration / recovery ────────────────────────────────


async def reserve_kb_create_in_tx(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    original_operation_id: str,
    idempotency_key: str,
    backend_ref: str,
    collection_name: str,
    request_fingerprint: bytes,
) -> dict[str, Any]:
    """Register the deterministic KB_CREATE target in the KB-row transaction.

    UNIQUE(tenant_id, kind, original_id) makes the original kb_id the stable
    identity; a retry returns the same work row instead of creating a second
    target. The collection name/dimension/backend are fixed at acceptance.
    """
    await set_tenant_context(conn, tenant_id)
    row = await conn.fetchrow(
        f"""
        INSERT INTO kb_tenant_work
            (tenant_id, kind, original_id, owner_id, epoch, state,
             kb_id, original_operation_id, idempotency_key,
             request_fingerprint, vector_backend_ref, collection_name,
             create_stage, create_outcome, create_attempt_count)
        VALUES ($1, 'KB_CREATE', $2, NULL, 0, 'ACCEPTED',
                $3, $4, $5, $6, $7, $8, 'KB_RECORDED', 'NOT_ATTEMPTED', 0)
        ON CONFLICT (tenant_id, kind, original_id) DO NOTHING
        RETURNING {_WORK_COLUMNS}
        """,
        _uuid(tenant_id),
        str(kb_id),
        _uuid(kb_id),
        _uuid(original_operation_id),
        idempotency_key,
        bytes(request_fingerprint),
        backend_ref,
        collection_name,
    )
    if row is not None:
        work = _work_row(row)
        assert work is not None
        return work
    existing = await conn.fetchrow(
        f"""
        SELECT {_WORK_COLUMNS}
          FROM kb_tenant_work
         WHERE tenant_id = $1 AND kind = 'KB_CREATE' AND original_id = $2
         FOR UPDATE
        """,
        _uuid(tenant_id),
        str(kb_id),
    )
    work = _work_row(existing)
    if work is None:
        raise RuntimeError("KB_CREATE work missing after conflict")
    if (
        str(work.get("idempotency_key") or "") != idempotency_key
        or bytes(work.get("request_fingerprint") or b"") != bytes(request_fingerprint)
        or str(work.get("collection_name") or "") != collection_name
        or str(work.get("vector_backend_ref") or "") != backend_ref
        or str(work.get("original_operation_id") or "")
        != str(original_operation_id)
    ):
        raise CommandFingerprintMismatchError(
            "KB_CREATE already exists with a different identity/fingerprint"
        )
    return work


async def begin_kb_dimension_probe_in_tx(
    conn: asyncpg.Connection,
    *,
    work_id: str,
    owner_id: str,
    epoch: int,
) -> dict[str, Any] | None:
    row = await conn.fetchrow(
        f"""
        UPDATE kb_tenant_work
           SET state = 'RUNNING',
               owner_id = $2,
               epoch = $3,
               create_stage = 'DIMENSION_PROBE',
               lease_until = now() + ($4::bigint * interval '1 second'),
               updated_at = now()
         WHERE work_id = $1
           AND kind = 'KB_CREATE'
           AND state IN ('ACCEPTED', 'RUNNING')
           AND create_stage IN ('KB_RECORDED', 'DIMENSION_PROBE')
         RETURNING {_WORK_COLUMNS}
        """,
        _uuid(work_id),
        owner_id,
        epoch,
        DEFAULT_WORK_LEASE_SECONDS,
    )
    return _work_row(row)


async def begin_kb_collection_create_in_tx(
    conn: asyncpg.Connection,
    *,
    work_id: str,
    owner_id: str,
    epoch: int,
    dimension: int,
) -> dict[str, Any]:
    """Second gate before the Milvus create call.

    Locks the tenant fence and the work row in that order, verifies OPEN and
    the original owner/epoch, persists the dimension and attempt count, then
    lets the caller commit before making the external call.

    Return contains ``_outcome``: claimed, cancelled, closed, stale,
    in_progress, or already_done.
    """
    work = await conn.fetchrow(
        "SELECT tenant_id FROM kb_tenant_work WHERE work_id = $1",
        _uuid(work_id),
    )
    if work is None:
        raise RuntimeError("KB_CREATE work does not exist")
    fence = await lock_tenant_fence(
        conn, tenant_id=str(work["tenant_id"]), scope_key=tenant_scope_key()
    )
    row = await conn.fetchrow(
        f"""
        SELECT {_WORK_COLUMNS}
          FROM kb_tenant_work
         WHERE work_id = $1
         FOR UPDATE
        """,
        _uuid(work_id),
    )
    current = _work_row(row)
    if current is None:
        raise RuntimeError("KB_CREATE work vanished while locking")
    state = str(current["state"])
    if state == "DONE":
        current["_outcome"] = "already_done"
        return current
    if state == "CLOSING" or (fence is not None and str(fence["state"]) != "OPEN"):
        if int(current.get("create_attempt_count") or 0) == 0 and str(
            current.get("create_stage") or ""
        ) in ("KB_RECORDED", "DIMENSION_PROBE"):
            cancelled = await conn.fetchrow(
                f"""
                UPDATE kb_tenant_work
                   SET create_stage = 'CANCELLED_BEFORE_CREATE',
                       create_outcome = 'NOT_ATTEMPTED',
                       state = 'DONE',
                       lease_until = NULL,
                       updated_at = now()
                 WHERE work_id = $1
                 RETURNING {_WORK_COLUMNS}
                """,
                _uuid(work_id),
            )
            result = _work_row(cancelled)
            assert result is not None
            if current.get("original_operation_id"):
                await close_operation_for_tenant_closing_in_tx(
                    conn,
                    tenant_id=str(work["tenant_id"]),
                    operation_id=str(current["original_operation_id"]),
                )
            result["_outcome"] = "cancelled"
            return result
        current["_outcome"] = "closed"
        return current
    if str(current.get("owner_id") or "") != owner_id or int(
        current.get("epoch") or 0
    ) != epoch:
        current["_outcome"] = "stale"
        return current
    if str(current.get("create_stage") or "") in (
        "CREATE_DISPATCHING",
        "CREATE_UNKNOWN",
        "COLLECTION_PRESENT",
        "METADATA_RECORDED",
    ):
        current["_outcome"] = "in_progress"
        return current

    updated = await conn.fetchrow(
        f"""
        UPDATE kb_tenant_work
           SET create_stage = 'CREATE_DISPATCHING',
               dimension = $4,
               create_attempt_count = create_attempt_count + 1,
               state = 'RUNNING',
               lease_until = now() + ($5::bigint * interval '1 second'),
               observed_at = now(),
               updated_at = now()
         WHERE work_id = $1 AND owner_id = $2 AND epoch = $3
         RETURNING {_WORK_COLUMNS}
        """,
        _uuid(work_id),
        owner_id,
        epoch,
        int(dimension),
        DEFAULT_WORK_LEASE_SECONDS,
    )
    result = _work_row(updated)
    if result is None:
        current["_outcome"] = "stale"
        return current
    result["_outcome"] = "claimed"
    return result


async def record_kb_collection_result_in_tx(
    conn: asyncpg.Connection,
    *,
    work_id: str,
    owner_id: str,
    epoch: int,
    result: dict[str, Any],
) -> dict[str, Any] | None:
    """Persist the external collection result and, on PRESENT, vector_store_id.

    UNKNOWN is recorded as CREATE_UNKNOWN/UNKNOWN so Drain keeps waiting; a
    single absent query is never treated as a completed ABSENT result here.
    """
    outcome = str(result.get("outcome") or "").upper()
    if outcome not in ("PRESENT", "ABSENT", "UNKNOWN"):
        raise ValueError(f"invalid KB_CREATE result outcome: {outcome!r}")
    work = await conn.fetchrow(
        f"""
        SELECT {_WORK_COLUMNS}
          FROM kb_tenant_work
         WHERE work_id = $1
         FOR UPDATE
        """,
        _uuid(work_id),
    )
    current = _work_row(work)
    if current is None:
        return None
    if str(current.get("owner_id") or "") != owner_id or int(
        current.get("epoch") or 0
    ) != epoch:
        return None

    observed_at = result.get("observed_at") or datetime.now(timezone.utc)
    if outcome == "PRESENT":
        vector_store_id = str(
            result.get("vector_store_id") or current.get("collection_name") or ""
        )
        updated = await conn.fetchrow(
            f"""
            UPDATE kb_tenant_work
               SET create_stage = 'COLLECTION_PRESENT',
                   create_outcome = 'PRESENT',
                   state = 'RUNNING',
                   dimension = COALESCE($4, dimension),
                   observed_at = $5,
                   updated_at = now()
             WHERE work_id = $1 AND owner_id = $2 AND epoch = $3
             RETURNING {_WORK_COLUMNS}
            """,
            _uuid(work_id),
            owner_id,
            epoch,
            result.get("dimension"),
            observed_at,
        )
        await conn.execute(
            """
            UPDATE knowledge_bases
               SET vector_store_id = $3, updated_at = now()
             WHERE id = $1 AND tenant_id = $2
            """,
            _uuid(str(current["kb_id"])),
            _uuid(str(current["tenant_id"])),
            vector_store_id,
        )
        return _work_row(updated)
    if outcome == "ABSENT":
        updated = await conn.fetchrow(
            f"""
            UPDATE kb_tenant_work
               SET create_stage = 'CREATE_UNKNOWN',
                   create_outcome = 'ABSENT',
                   state = 'DONE',
                   lease_until = NULL,
                   observed_at = $2,
                   updated_at = now()
             WHERE work_id = $1
             RETURNING {_WORK_COLUMNS}
            """,
            _uuid(work_id),
            observed_at,
        )
        return _work_row(updated)
    updated = await conn.fetchrow(
        f"""
        UPDATE kb_tenant_work
           SET create_stage = 'CREATE_UNKNOWN',
               create_outcome = 'UNKNOWN',
               state = 'UNKNOWN',
               observed_at = $2,
               updated_at = now()
         WHERE work_id = $1
         RETURNING {_WORK_COLUMNS}
        """,
        _uuid(work_id),
        observed_at,
    )
    return _work_row(updated)


async def mark_kb_create_metadata_recorded_in_tx(
    conn: asyncpg.Connection,
    *,
    work_id: str,
    owner_id: str,
    epoch: int,
) -> dict[str, Any] | None:
    row = await conn.fetchrow(
        f"""
        UPDATE kb_tenant_work
           SET create_stage = 'METADATA_RECORDED',
               create_outcome = 'PRESENT',
               state = 'DONE',
               lease_until = NULL,
               observed_at = now(),
               updated_at = now()
         WHERE work_id = $1
           AND owner_id = $2
           AND epoch = $3
           AND state IN ('ACCEPTED', 'RUNNING', 'CLOSING', 'UNKNOWN')
         RETURNING {_WORK_COLUMNS}
        """,
        _uuid(work_id),
        owner_id,
        epoch,
    )
    return _work_row(row)


# ── drain / cancellation ────────────────────────────────────────────────────


async def cancel_unstarted_kb_creates_in_tx(
    conn: asyncpg.Connection, *, command_id: str
) -> int:
    """Cancel KB_CREATE work that never dispatched an external create.

    The original kb_operations row is closed with the existing ``failed``
    terminal state plus a stable TENANT_CLOSING reason (the old enum has no
    CANCELLED value; clients are not forced to learn a new enum).
    """
    command = await conn.fetchrow(
        "SELECT tenant_id FROM kb_tenant_commands WHERE command_id = $1",
        _uuid(command_id),
    )
    if command is None:
        return 0
    tenant_id = command["tenant_id"]
    rows = await conn.fetch(
        """
        SELECT work_id, original_operation_id
          FROM kb_tenant_work
         WHERE tenant_id = $1
           AND kind = 'KB_CREATE'
           AND state IN ('ACCEPTED', 'RUNNING', 'CLOSING')
           AND create_attempt_count = 0
           AND create_stage IN ('KB_RECORDED', 'DIMENSION_PROBE')
         FOR UPDATE
        """,
        tenant_id,
    )
    count = 0
    for row in rows:
        await conn.execute(
            """
            UPDATE kb_tenant_work
               SET create_stage = 'CANCELLED_BEFORE_CREATE',
                   create_outcome = 'NOT_ATTEMPTED',
                   state = 'DONE',
                   lease_until = NULL,
                   updated_at = now()
             WHERE work_id = $1
            """,
            row["work_id"],
        )
        if row.get("original_operation_id"):
            await close_operation_for_tenant_closing_in_tx(
                conn,
                tenant_id=str(tenant_id),
                operation_id=str(row["original_operation_id"]),
            )
        count += 1
    return count


async def cancel_undispatched_outbox_in_tx(
    conn: asyncpg.Connection, *, command_id: str
) -> int:
    """Cancel never-published outbox events for the closing tenant.

    The event row is kept (with cancelled_at) for traceability; its original
    kb_operations task is closed as failed + TENANT_CLOSING. Nothing is
    published and the whole NATS stream is never deleted.
    """
    command = await conn.fetchrow(
        "SELECT tenant_id FROM kb_tenant_commands WHERE command_id = $1",
        _uuid(command_id),
    )
    if command is None:
        return 0
    tenant_id = command["tenant_id"]
    rows = await conn.fetch(
        """
        SELECT id, payload
          FROM kb_outbox_events
         WHERE tenant_id = $1
           AND published = FALSE
           AND cancelled_at IS NULL
         FOR UPDATE
        """,
        tenant_id,
    )
    if not rows:
        return 0
    event_ids = [int(r["id"]) for r in rows]
    await conn.execute(
        """
        UPDATE kb_outbox_events
           SET cancelled_at = now()
         WHERE id = ANY($1::bigint[])
        """,
        event_ids,
    )
    for row in rows:
        payload = _jsonb(row.get("payload"))
        task_id = str(payload.get("task_id") or "")
        if task_id:
            try:
                _uuid(task_id)
            except ValueError:
                continue
            await close_operation_for_tenant_closing_in_tx(
                conn, tenant_id=str(tenant_id), operation_id=task_id
            )
    return len(event_ids)


async def close_operation_for_tenant_closing_in_tx(
    conn: asyncpg.Connection, *, tenant_id: str, operation_id: str
) -> bool:
    await set_tenant_context(conn, tenant_id)
    result = await conn.execute(
        """
        UPDATE kb_operations
           SET status = 'failed',
               result = jsonb_build_object(
                   'reason_code', 'TENANT_CLOSING',
                   'error', 'TENANT_CLOSING'
               ),
               completed_at = now(),
               updated_at = now()
         WHERE id = $1 AND tenant_id = $2
           AND status NOT IN ('completed', 'failed')
        """,
        _uuid(operation_id),
        _uuid(tenant_id),
    )
    return result == "UPDATE 1"


async def mark_outbox_cancelled_batch(
    conn: asyncpg.Connection, *, event_ids: list[int]
) -> int:
    if not event_ids:
        return 0
    result = await conn.execute(
        """
        UPDATE kb_outbox_events
           SET cancelled_at = now()
         WHERE id = ANY($1::bigint[])
           AND published = FALSE
           AND cancelled_at IS NULL
        """,
        event_ids,
    )
    try:
        return int(result.split()[-1])
    except (IndexError, ValueError):
        return 0


async def cancel_outbox_events_for_closure_in_tx(
    conn: asyncpg.Connection, *, events: list[dict[str, Any]]
) -> int:
    """Cancel events the dispatcher found under a closing tenant.

    The event row stays (cancelled_at) and its original task is closed with
    failed + TENANT_CLOSING if it never got a consumer.
    """
    if not events:
        return 0
    event_ids = [int(e["id"]) for e in events if e.get("id") is not None]
    for event in events:
        payload = _jsonb(event.get("payload"))
        task_id = str(payload.get("task_id") or "")
        if not task_id:
            continue
        try:
            _uuid(task_id)
        except ValueError:
            continue
        await close_operation_for_tenant_closing_in_tx(
            conn,
            tenant_id=str(event.get("tenant_id") or ""),
            operation_id=task_id,
        )
    return await mark_outbox_cancelled_batch(conn, event_ids=event_ids)


async def get_drain_status(
    conn: asyncpg.Connection, *, tenant_id: str, command_id: str
) -> dict[str, Any]:
    """Read current drain facts; no write and no external call."""
    await set_tenant_context(conn, tenant_id)
    work_rows = await conn.fetch(
        f"""
        SELECT {_WORK_COLUMNS}
          FROM kb_tenant_work
         WHERE tenant_id = $1
           AND state IN ('ACCEPTED', 'RUNNING', 'CLOSING', 'UNKNOWN')
         ORDER BY updated_at ASC
        """,
        _uuid(tenant_id),
    )
    works = [w for row in work_rows if (w := _work_row(row)) is not None]
    upload_rows = await conn.fetch(
        """
        SELECT issue_id, state, expires_at
          FROM kb_upload_issues
         WHERE tenant_id = $1 AND state <> 'QUIESCED'
         ORDER BY expires_at ASC
        """,
        _uuid(tenant_id),
    )
    uploads = [dict(r) for r in upload_rows]
    unsent_outbox = await conn.fetchval(
        """
        SELECT COUNT(*)
          FROM kb_outbox_events
         WHERE tenant_id = $1
           AND published = FALSE
           AND cancelled_at IS NULL
        """,
        _uuid(tenant_id),
    )
    command = await conn.fetchrow(
        """
        SELECT phase, effect FROM kb_tenant_commands
         WHERE command_id = $1 AND tenant_id = $2
        """,
        _uuid(command_id),
        _uuid(tenant_id),
    )
    return {
        "works": works,
        "uploads": uploads,
        "unsent_outbox_count": int(unsent_outbox or 0),
        "command_phase": str(command["phase"]) if command else None,
        "command_effect": str(command["effect"]) if command and command["effect"] else None,
    }


async def list_kbs_for_disposition(
    conn: asyncpg.Connection, *, tenant_id: str
) -> list[dict[str, Any]]:
    """List all KB rows including soft-deleted history."""
    await set_tenant_context(conn, tenant_id)
    rows = await conn.fetch(
        """
        SELECT id, tenant_id, name, description, embedding_model, chunk_size,
               top_k, score_threshold, retrieval_mode,
               default_inference_service, ocr_enabled, status,
               vector_store_id, doc_count, created_at, updated_at
          FROM knowledge_bases
         WHERE tenant_id = $1
         ORDER BY created_at ASC
        """,
        _uuid(tenant_id),
    )
    return [dict(r) for r in rows]


async def count_documents_for_disposition(
    conn: asyncpg.Connection, *, tenant_id: str
) -> int:
    await set_tenant_context(conn, tenant_id)
    value = await conn.fetchval(
        "SELECT COUNT(*) FROM kb_documents WHERE tenant_id = $1",
        _uuid(tenant_id),
    )
    return int(value or 0)


async def list_tenant_outbox_events(
    conn: asyncpg.Connection, *, tenant_id: str
) -> list[dict[str, Any]]:
    await set_tenant_context(conn, tenant_id)
    rows = await conn.fetch(
        """
        SELECT id, payload, published, cancelled_at
          FROM kb_outbox_events
         WHERE tenant_id = $1 AND published = FALSE
         ORDER BY created_at ASC
        """,
        _uuid(tenant_id),
    )
    return [dict(r) for r in rows]
