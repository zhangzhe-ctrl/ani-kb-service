"""KB catalog/vector/object disposal core (S3-KB-DATA, tenant-space v1.8.4).

Replaces the S3-KB-CONTROL ``KB_DISPOSAL_NOT_IMPLEMENTED`` placeholder with
the real owner-side disposal worker. It owns:

  - resolving the original Milvus collection target from the persistent KB
    row / KB_CREATE journal / verified deterministic legacy name (never from
    an empty directory or one missing query);
  - the per-KB catalog cascade, Milvus collection drop and RustFS prefix
    cleanup, each with its own persisted phase;
  - the RETAIN capability boundary (no archive delivery exists in this
    package, so non-empty RETAIN stays unsupported and keeps the source).

External calls never run inside a DB transaction. The close command is loaded
from persistent state (``kb_tenant_commands`` + ``kb_tenant_fences``); a
request-supplied disposition/header cannot bypass the frozen policy.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from app.object_store import (
    ObjectStoreError,
    RustfsObjectStore,
    get_default_object_store,
)
from app.repositories import kb_disposal as disposal_repo
from app.repositories import tenant_lifecycle as lifecycle_repo
from app.vector_store import (
    MilvusVectorStore,
    VectorStoreError,
    get_default_vector_store,
)

logger = logging.getLogger(__name__)

_ACTIVE_WORK_STATES = frozenset({"ACCEPTED", "RUNNING", "CLOSING"})
_ACTIVE_KB_CREATE_STAGES = frozenset(
    {
        "KB_RECORDED",
        "DIMENSION_PROBE",
        "CREATE_DISPATCHING",
        "CREATE_UNKNOWN",
        "COLLECTION_PRESENT",
    }
)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _as_utc(value: datetime | str | None) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _vector_store_name(kb_id: str) -> str:
    """Original deterministic collection rule (same as CreateKB)."""
    return f"kb_{kb_id.replace('-', '')}"


def object_version_scope(
    *,
    tenant_id: str,
    kb_id: str,
    storage_backend_ref: str,
    bucket: str,
    object_prefix: str,
) -> dict[str, str]:
    """Build one trusted object-version scan scope.

    The fixed range is the original ``{kb_id}/`` prefix, never a tenant UUID
    prefix; the bucket/backend come from the persisted/verified mapping, not
    from a request. Reused by the read-only precheck and the close worker so
    both consume the same enumeration contract.
    """
    tenant = str(tenant_id or "").strip()
    kb = str(kb_id or "").strip()
    backend = str(storage_backend_ref or "").strip()
    bucket_name = str(bucket or "").strip()
    prefix = str(object_prefix or "")
    if not tenant or not kb or not backend or not bucket_name:
        raise ValueError(
            "object version scope requires tenant_id, kb_id, "
            "storage_backend_ref and bucket"
        )
    expected_prefix = f"{kb}/"
    if prefix != expected_prefix:
        raise ValueError(
            f"object version scope prefix {prefix!r} is not the original "
            f"KB range {expected_prefix!r}"
        )
    return {
        "tenant_id": tenant,
        "kb_id": kb,
        "storage_backend_ref": backend,
        "bucket": bucket_name,
        "object_prefix": prefix,
    }


class KBDisposalService:
    """Owner-side DisposeTenantKB worker and its ordinary-Delete helpers."""

    def __init__(
        self,
        *,
        pool: Any | None = None,
        vector_store: MilvusVectorStore | None = None,
        object_store: RustfsObjectStore | None = None,
        session_cache: Any | None = None,
    ) -> None:
        self._pool = pool
        self._vector_store = (
            vector_store if vector_store is not None else get_default_vector_store()
        )
        self._object_store = (
            object_store if object_store is not None else get_default_object_store()
        )
        self._session_cache = session_cache

    # ── command entry point ─────────────────────────────────────────────────

    async def process(self, *, tenant_id: str, command_id: str) -> dict[str, Any] | None:
        """Advance one persisted DisposeTenantKB command.

        Safe to call repeatedly (RPC retry + periodic worker): terminal or
        non-retryable rows are returned unchanged; incomplete rows continue
        from their persisted per-KB phases.
        """
        if self._pool is None:
            raise RuntimeError("DB pool not configured")
        async with self._pool.acquire() as conn:
            command = await lifecycle_repo.get_command(
                conn, tenant_id=tenant_id, command_id=command_id
            )
        if command is None:
            return None
        if str(command.get("action") or "") != "DISPOSE":
            raise ValueError("command is not a DisposeTenantKB command")
        if lifecycle_repo.command_is_terminal(command):
            return command

        scope = str(command.get("scope") or lifecycle_repo.tenant_scope_key())
        fence = await self._get_fence(tenant_id=tenant_id, scope=scope)
        if fence is None:
            return await self._set_command(
                command_id,
                phase="BLOCKED",
                owner_phase="WAIT_FENCE",
                reason_code=lifecycle_repo.TENANT_NOT_FENCED,
                reason_message="tenant close fence does not exist",
                retryable=False,
            )
        state = str(fence.get("state") or "")
        if state == "OPEN":
            return await self._set_command(
                command_id,
                phase="BLOCKED",
                owner_phase="WAIT_FENCE",
                reason_code=lifecycle_repo.TENANT_NOT_FENCED,
                reason_message="tenant is not fenced",
                retryable=False,
            )
        if state == "CLOSED":
            return await self._set_command(
                command_id,
                phase="BLOCKED",
                owner_phase="TENANT_CLOSED",
                reason_code=lifecycle_repo.TENANT_CLOSED,
                reason_message="tenant is already closed",
                retryable=False,
            )
        if str(fence.get("close_operation_id") or "") != str(
            command.get("operation_id") or ""
        ):
            return await self._set_command(
                command_id,
                phase="BLOCKED",
                owner_phase="WAIT_FENCE",
                reason_code=lifecycle_repo.TENANT_CLOSE_MISMATCH,
                reason_message=(
                    "command operation_id does not match the frozen close "
                    "operation"
                ),
                retryable=False,
            )
        disposition = str(fence.get("disposition") or "")
        if disposition not in ("RETAIN", "PURGE"):
            return await self._set_command(
                command_id,
                phase="BLOCKED",
                owner_phase="WAIT_FENCE",
                reason_code=lifecycle_repo.DISPOSITION_MISMATCH,
                reason_message="frozen fence disposition is not RETAIN/PURGE",
                retryable=False,
            )

        retention_until = _as_utc(fence.get("retention_until"))
        if retention_until is not None and retention_until > _utcnow():
            return await self._set_command(
                command_id,
                phase="BLOCKED",
                owner_phase="WAIT_RETENTION",
                reason_code=lifecycle_repo.RETENTION_PERIOD_ACTIVE,
                reason_message=(
                    "retention_until has not elapsed; source data is kept"
                ),
                retryable=True,
            )

        drained = await self._drain_state(
            tenant_id=tenant_id,
            scope=scope,
            operation_id=str(command.get("operation_id") or ""),
            command_id=command_id,
        )
        if drained is not None:
            return await self._set_command(command_id, **drained)

        if disposition == "RETAIN":
            return await self._process_retain(
                tenant_id=tenant_id, command_id=command_id
            )
        return await self._process_purge(
            tenant_id=tenant_id, command=command, scope=scope
        )

    async def _get_fence(
        self, *, tenant_id: str, scope: str
    ) -> dict[str, Any] | None:
        async with self._pool.acquire() as conn:
            return await lifecycle_repo.get_tenant_fence(
                conn, tenant_id=tenant_id, scope_key=scope
            )

    async def _set_command(
        self, command_id: str, **kwargs: Any
    ) -> dict[str, Any] | None:
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                return await lifecycle_repo.update_command_result_in_tx(
                    conn, command_id=command_id, **kwargs
                )

    async def _drain_state(
        self,
        *,
        tenant_id: str,
        scope: str,
        operation_id: str,
        command_id: str,
    ) -> dict[str, Any] | None:
        """Return a blocked command update while Drain has unfinished work."""
        async with self._pool.acquire() as conn:
            if not await lifecycle_repo.has_succeeded_drain(
                conn,
                tenant_id=tenant_id,
                scope_key=scope,
                operation_id=operation_id,
            ):
                return {
                    "phase": "BLOCKED",
                    "owner_phase": "WAIT_DRAIN",
                    "reason_code": lifecycle_repo.DEPENDENCIES_NOT_DRAINED,
                    "reason_message": "DrainTenantKB has not completed",
                    "retryable": True,
                }
            status = await lifecycle_repo.get_drain_status(
                conn,
                tenant_id=tenant_id,
                command_id=command_id,
            )
        uploads = status.get("uploads") or []
        if uploads:
            return {
                "phase": "BLOCKED",
                "owner_phase": "WAIT_UPLOAD_QUIET",
                "reason_code": lifecycle_repo.UPLOADS_NOT_QUIESCED,
                "reason_message": (
                    "signed upload issues are not quiesced; source data is kept"
                ),
                "retryable": True,
            }
        if int(status.get("unsent_outbox_count") or 0) > 0:
            return {
                "phase": "BLOCKED",
                "owner_phase": "WAIT_OUTBOX",
                "reason_code": lifecycle_repo.DEPENDENCIES_NOT_DRAINED,
                "reason_message": "unsent outbox events remain",
                "retryable": True,
            }
        works = status.get("works") or []
        if works:
            unknown = any(
                str(w.get("state") or "") == "UNKNOWN"
                or str(w.get("create_outcome") or "") == "UNKNOWN"
                for w in works
            )
            return {
                "phase": "BLOCKED",
                "owner_phase": "WAIT_KB_CREATE",
                "reason_code": (
                    lifecycle_repo.KB_CREATE_RESULT_UNKNOWN
                    if unknown
                    else lifecycle_repo.KB_CREATE_IN_PROGRESS
                ),
                "reason_message": (
                    "original parse/rebuild/query/KB_CREATE work is still "
                    "unresolved; source data is kept"
                ),
                "retryable": True,
            }
        return None

    # ── RETAIN ──────────────────────────────────────────────────────────────

    async def _process_retain(
        self, *, tenant_id: str, command_id: str
    ) -> dict[str, Any] | None:
        assets = await self._retain_asset_count(tenant_id=tenant_id)
        if assets > 0:
            # No verified archive delivery exists in this package. Keeping
            # the source is the only correct result; never downgrade RETAIN
            # to PURGE and never claim a fake backup.
            return await self._set_command(
                command_id,
                phase="BLOCKED",
                owner_phase="RETENTION_UNSUPPORTED",
                reason_code=lifecycle_repo.RETENTION_UNSUPPORTED,
                reason_message=(
                    "no supported archive delivery exists for KB catalog/"
                    "documents/images/vectors; source data is kept"
                ),
                retryable=False,
                result_ref=None,
            )
        return await self._set_command(
            command_id,
            phase="SUCCEEDED",
            effect="RETAINED",
            owner_phase="RETAINED",
            reason_code="",
            reason_message="empty KB inventory retained",
            retryable=False,
            result_ref=f"kb-retain:{tenant_id}:{command_id}",
        )

    async def _retain_asset_count(self, *, tenant_id: str) -> int:
        async with self._pool.acquire() as conn:
            kbs = await lifecycle_repo.list_kbs_for_disposition(
                conn, tenant_id=tenant_id
            )
            docs = await lifecycle_repo.count_documents_for_disposition(
                conn, tenant_id=tenant_id
            )
            works = await lifecycle_repo.list_tenant_work(
                conn, tenant_id=tenant_id
            )
            issues = await lifecycle_repo.list_pending_upload_issues(
                conn, tenant_id=tenant_id
            )
            items = await disposal_repo.list_disposal_items(
                conn, tenant_id=tenant_id
            )
        count = len(kbs) + int(docs) + len(issues) + len(items)
        for work in works:
            kind = str(work.get("kind") or "")
            if kind != "KB_CREATE":
                count += 1
                continue
            state = str(work.get("state") or "")
            outcome = str(work.get("create_outcome") or "")
            stage = str(work.get("create_stage") or "")
            if (
                state in _ACTIVE_WORK_STATES
                or state == "UNKNOWN"
                or outcome in ("PRESENT", "UNKNOWN")
                or (
                    stage not in ("CANCELLED_BEFORE_CREATE",)
                    and outcome != "ABSENT"
                )
            ):
                count += 1
        return count

    # ── PURGE ───────────────────────────────────────────────────────────────

    async def _process_purge(
        self,
        *,
        tenant_id: str,
        command: dict[str, Any],
        scope: str,
    ) -> dict[str, Any] | None:
        command_id = str(command["command_id"])
        async with self._pool.acquire() as conn:
            targets = await disposal_repo.list_disposal_target_ids(
                conn, tenant_id=tenant_id
            )
        if not targets:
            # Nothing in the tenant: a controlled empty result still proves
            # no KB catalog/vector/object asset was skipped.
            return await self._set_command(
                command_id,
                phase="SUCCEEDED",
                effect="RETIRED",
                owner_phase="RETIRED",
                reason_code="",
                reason_message="empty KB inventory",
                retryable=False,
                result_ref=f"kb-dispose:{tenant_id}:{command_id}",
            )

        await self._ensure_disposal_items(
            tenant_id=tenant_id,
            command=command,
            targets=targets,
        )
        async with self._pool.acquire() as conn:
            items = await disposal_repo.list_disposal_items(
                conn, tenant_id=tenant_id, command_id=command_id
            )
        if not items:
            return await self._set_command(
                command_id,
                phase="BLOCKED",
                owner_phase="WAIT_KB_CREATE",
                reason_code=disposal_repo.ORIGINAL_TARGET_UNKNOWN,
                reason_message=(
                    "KB inventory exists but no disposal row could be "
                    "established; source data is kept"
                ),
                retryable=True,
                result_ref=f"kb-dispose:{tenant_id}:{command_id}",
            )

        for item in items:
            await self._process_item(
                tenant_id=tenant_id,
                command=command,
                scope=scope,
                item=item,
            )

        async with self._pool.acquire() as conn:
            observation = await disposal_repo.observe_disposal(
                conn, tenant_id=tenant_id, command_id=command_id
            )
        return await self._finalize(
            tenant_id=tenant_id,
            command_id=command_id,
            observation=observation,
        )

    async def _ensure_disposal_items(
        self,
        *,
        tenant_id: str,
        command: dict[str, Any],
        targets: list[str],
    ) -> None:
        async with self._pool.acquire() as conn:
            kbs = await lifecycle_repo.list_kbs_for_disposition(
                conn, tenant_id=tenant_id
            )
            works = await lifecycle_repo.list_tenant_work(
                conn, tenant_id=tenant_id
            )
        kbs_by_id = {str(kb["id"]): kb for kb in kbs}
        works_by_id = {
            str(w["kb_id"]): w
            for w in works
            if str(w.get("kind") or "") == "KB_CREATE" and w.get("kb_id")
        }

        for kb_id in targets:
            kb_row = kbs_by_id.get(kb_id)
            work = works_by_id.get(kb_id)
            async with self._pool.acquire() as conn:
                existing = await disposal_repo.get_disposal_item(
                    conn, tenant_id=tenant_id, kb_id=kb_id
                )
            if (
                existing is not None
                and existing.get("vector_store_id")
                and str(existing.get("vector_create_outcome") or "") == "PRESENT"
                and existing.get("vector_identity_source")
            ):
                # A repeated close invocation reads the already persisted
                # target instead of re-probing a legacy name (which is absent
                # after the first successful drop and must not flip the item
                # back to unresolved).
                resolution = {
                    "status": "READY",
                    "target": existing.get("vector_store_id"),
                    "backend_ref": (
                        existing.get("vector_backend_ref")
                        or disposal_repo.vector_backend_ref()
                    ),
                    "identity_source": existing.get("vector_identity_source"),
                    "outcome": "PRESENT",
                    "checked_at": existing.get("vector_target_checked_at"),
                    "reason_code": "",
                }
            else:
                resolution = await self.resolve_original_collection_target(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    kb_row=kb_row,
                    work=work,
                )
            snapshot = (
                disposal_repo.kb_source_snapshot(kb_row)
                if kb_row is not None
                else {}
            )
            work_id = str(work["work_id"]) if work is not None else None
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    try:
                        item = await disposal_repo.reserve_kb_disposal_in_tx(
                            conn,
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            command_id=str(command["command_id"]),
                            tenant_close_command_id=str(command["command_id"]),
                            vector_store_id=resolution.get("target"),
                            vector_backend_ref=resolution.get("backend_ref"),
                            vector_identity_source=resolution.get("identity_source"),
                            vector_original_work_id=work_id,
                            vector_create_outcome=(
                                resolution.get("outcome") or "UNKNOWN"
                            ),
                            vector_target_checked_at=resolution.get("checked_at"),
                            object_prefix=f"{kb_id}/",
                            storage_backend_ref=disposal_repo.object_backend_ref(),
                            disposition="PURGE",
                            source_snapshot=snapshot,
                            last_error=resolution.get("reason_code") or None,
                        )
                    except disposal_repo.DisposalConflictError as conflict:
                        # An existing disposal row (e.g. ordinary DeleteKB)
                        # cannot be silently rewritten. Keep the source and
                        # surface REVIEW; never pick one target.
                        await disposal_repo.mark_item_review_in_tx(
                            conn,
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            last_error=(
                                f"{disposal_repo.DISPOSAL_INTENT_CONFLICT}: "
                                f"{conflict}"
                            ),
                        )
                        continue
                    status = str(resolution.get("status") or "")
                    if status == "REVIEW":
                        await disposal_repo.mark_item_review_in_tx(
                            conn,
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            last_error=(
                                resolution.get("reason_code")
                                or disposal_repo.ORIGINAL_TARGET_CONFLICT
                            ),
                        )
                    elif status != "READY":
                        await disposal_repo.mark_item_unresolved_in_tx(
                            conn,
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            last_error=(
                                resolution.get("reason_code")
                                or disposal_repo.ORIGINAL_TARGET_UNKNOWN
                            ),
                        )
            if item is None:  # pragma: no cover — reserve always returns a row
                raise RuntimeError("failed to reserve KB disposal item")

    async def _process_item(
        self,
        *,
        tenant_id: str,
        command: dict[str, Any],
        scope: str,
        item: dict[str, Any],
    ) -> None:
        kb_id = str(item["kb_id"])
        last_error = str(item.get("last_error") or "")
        if (
            disposal_repo.ORIGINAL_TARGET_CONFLICT in last_error
            or disposal_repo.DISPOSAL_INTENT_CONFLICT in last_error
        ):
            # Identity conflict: do not pick one target or cascade anything.
            return
        if (
            str(item.get("vector_create_outcome") or "") == "UNKNOWN"
            or not item.get("vector_identity_source")
        ):
            # Target not yet certain (in-flight create / legacy mapping).
            # Never delete the catalog or external data on a guess.
            return

        if str(item.get("catalog_phase") or "") != "DONE":
            await self._apply_catalog(
                tenant_id=tenant_id,
                command=command,
                scope=scope,
                item=item,
            )
            item = await self._reload_item(tenant_id=tenant_id, kb_id=kb_id)
            if str(item.get("catalog_phase") or "") != "DONE":
                # Do not delete external data while the authoritative catalog
                # transaction has not completed.
                return

        if str(item.get("vector_phase") or "") != "DONE":
            await self.apply_vector_disposal(
                tenant_id=tenant_id, command=command, item=item
            )
            item = await self._reload_item(tenant_id=tenant_id, kb_id=kb_id)

        if (
            str(item.get("object_phase") or "") != "DONE"
            or item.get("object_verified_at") is None
        ):
            # An old object_phase=DONE row without object_verified_at was not
            # produced by the complete version contract (V.8); reverify it
            # inside the same unfinished close command.
            await self.apply_object_disposal(
                tenant_id=tenant_id, command=command, item=item
            )

    async def _apply_catalog(
        self,
        *,
        tenant_id: str,
        command: dict[str, Any],
        scope: str,
        item: dict[str, Any],
    ) -> None:
        kb_id = str(item["kb_id"])
        try:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    await self._verify_destructive_preconditions_in_tx(
                        conn, tenant_id=tenant_id, command=command, scope=scope
                    )
                    sessions = await disposal_repo.apply_catalog_disposal(
                        conn,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        vector_store_id=item.get("vector_store_id"),
                        vector_backend_ref=item.get("vector_backend_ref"),
                        vector_identity_source=item.get("vector_identity_source"),
                        vector_original_work_id=(
                            str(item["vector_original_work_id"])
                            if item.get("vector_original_work_id")
                            else None
                        ),
                        vector_create_outcome=str(
                            item.get("vector_create_outcome") or "UNKNOWN"
                        ),
                        vector_target_checked_at=item.get(
                            "vector_target_checked_at"
                        ),
                        source_snapshot=item.get("source_snapshot") or {},
                        result_ref=f"kb-disposal-item:{item['id']}",
                    )
            await self._clear_session_cache(sessions)
        except Exception as exc:  # noqa: BLE001 — persist and retry
            logger.exception(
                "KB disposal catalog cascade failed for tenant=%s kb=%s",
                tenant_id,
                kb_id,
            )
            await self._mark_catalog_blocked(
                tenant_id=tenant_id,
                kb_id=kb_id,
                last_error=f"{disposal_repo.CATALOG_DISPOSAL_FAILED}: {exc}",
            )

    async def _mark_catalog_blocked(
        self, *, tenant_id: str, kb_id: str, last_error: str
    ) -> None:
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                await disposal_repo.mark_catalog_blocked_in_tx(
                    conn,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    last_error=last_error,
                )

    async def _reload_item(self, *, tenant_id: str, kb_id: str) -> dict[str, Any]:
        async with self._pool.acquire() as conn:
            item = await disposal_repo.get_disposal_item(
                conn, tenant_id=tenant_id, kb_id=kb_id
            )
        if item is None:
            raise RuntimeError("disposal item vanished")
        return item

    async def _clear_session_cache(self, session_ids: list[str]) -> None:
        if self._session_cache is None or not session_ids:
            return
        for session_id in session_ids:
            try:
                await self._session_cache.delete_session(session_id=session_id)
            except Exception as exc:  # noqa: BLE001 — cache is auxiliary only
                logger.warning(
                    "KB disposal session cache cleanup failed for %s: %s",
                    session_id,
                    exc,
                )

    async def _verify_destructive_preconditions_in_tx(
        self,
        conn: Any,
        *,
        tenant_id: str,
        command: dict[str, Any],
        scope: str,
    ) -> None:
        """Recheck tenant/close/Drain/retention at the irreversible point."""
        fence = await lifecycle_repo.lock_tenant_fence(
            conn, tenant_id=tenant_id, scope_key=scope
        )
        if str(fence.get("state") or "") != "CLOSING":
            raise lifecycle_repo.TenantClosingError(
                "tenant fence is not CLOSING"
            )
        if str(fence.get("close_operation_id") or "") != str(
            command.get("operation_id") or ""
        ):
            raise lifecycle_repo.TenantCloseMismatchError(
                "close operation mismatch at destructive point"
            )
        if str(fence.get("disposition") or "") != "PURGE":
            raise lifecycle_repo.DispositionMismatchError(
                "destructive disposal requires the frozen PURGE disposition"
            )
        retention_until = _as_utc(fence.get("retention_until"))
        if retention_until is not None and retention_until > _utcnow():
            raise lifecycle_repo.TenantLifecycleError(
                "retention_until has not elapsed at destructive point"
            )
        if not await lifecycle_repo.has_succeeded_drain(
            conn,
            tenant_id=tenant_id,
            scope_key=scope,
            operation_id=str(command.get("operation_id") or ""),
        ):
            raise lifecycle_repo.TenantLifecycleError(
                "DrainTenantKB is not complete at destructive point"
            )
        status = await lifecycle_repo.get_drain_status(
            conn,
            tenant_id=tenant_id,
            command_id=str(command.get("command_id") or ""),
        )
        if (
            status.get("uploads")
            or int(status.get("unsent_outbox_count") or 0) > 0
            or status.get("works")
        ):
            raise lifecycle_repo.TenantLifecycleError(
                "write channels are not quiescent at destructive point"
            )

    # ── target resolution ───────────────────────────────────────────────────

    async def resolve_original_collection_target(
        self,
        *,
        tenant_id: str,
        kb_id: str,
        kb_row: dict[str, Any] | None,
        work: dict[str, Any] | None,
    ) -> dict[str, Any]:
        """Resolve the exact original vector target without creating anything.

        Only the original KB row, the S3-KB-CONTROL KB_CREATE journal (already
        persisted by the original create transaction) and a targeted
        deterministic-name probe for verified legacy rows are allowed. A
        single absent probe never becomes ABSENT: NONE_CONFIRMED requires a
        KB_CREATE row that proves the create was cancelled/never dispatched.
        """
        current_backend = disposal_repo.vector_backend_ref()
        kb_vector = (
            str(kb_row.get("vector_store_id") or "").strip()
            if kb_row is not None
            else None
        ) or None
        work_collection = (
            str(work.get("collection_name") or "").strip()
            if work is not None
            else None
        ) or None
        work_backend = (
            str(work.get("vector_backend_ref") or "").strip()
            if work is not None
            else None
        ) or None
        work_id = str(work["work_id"]) if work is not None else None
        now = _utcnow()

        def result(
            *,
            status: str,
            target: str | None = None,
            identity_source: str | None = None,
            outcome: str = "UNKNOWN",
            backend_ref: str | None = current_backend,
            checked_at: datetime | None = None,
            reason_code: str = "",
        ) -> dict[str, Any]:
            return {
                "status": status,
                "target": target,
                "identity_source": identity_source,
                "outcome": outcome,
                "backend_ref": backend_ref,
                "original_work_id": work_id,
                "checked_at": checked_at,
                "reason_code": reason_code,
            }

        if work is not None:
            state = str(work.get("state") or "")
            stage = str(work.get("create_stage") or "")
            outcome = str(work.get("create_outcome") or "")
            if work_backend and work_backend != current_backend:
                # The original target lives on a backend this deployment does
                # not verify; do not guess or drop a same-named collection.
                return result(
                    status="BLOCKED",
                    backend_ref=work_backend,
                    reason_code=disposal_repo.ORIGINAL_TARGET_UNKNOWN,
                )
            if kb_vector and work_collection and kb_vector != work_collection:
                return result(
                    status="REVIEW",
                    target=None,
                    identity_source=None,
                    outcome="UNKNOWN",
                    backend_ref=work_backend or current_backend,
                    reason_code=disposal_repo.ORIGINAL_TARGET_CONFLICT,
                )
            if outcome == "PRESENT" and (work_collection or kb_vector):
                target = work_collection or kb_vector
                return result(
                    status="READY",
                    target=target,
                    identity_source="KB_ROW" if kb_vector else "KB_CREATE",
                    outcome="PRESENT",
                    backend_ref=work_backend or current_backend,
                    checked_at=now,
                )
            if state == "DONE" and (
                outcome == "ABSENT" or stage == "CANCELLED_BEFORE_CREATE"
            ):
                if kb_vector:
                    return result(
                        status="REVIEW",
                        target=None,
                        identity_source=None,
                        outcome="UNKNOWN",
                        backend_ref=work_backend or current_backend,
                        reason_code=disposal_repo.ORIGINAL_TARGET_CONFLICT,
                    )
                return result(
                    status="READY",
                    target=None,
                    identity_source="NONE_CONFIRMED",
                    outcome="ABSENT",
                    backend_ref=work_backend or current_backend,
                    checked_at=now,
                )
            if state == "UNKNOWN" or outcome == "UNKNOWN":
                return result(
                    status="BLOCKED",
                    target=work_collection or kb_vector,
                    identity_source=(
                        "KB_CREATE" if work_collection else None
                    ),
                    outcome="UNKNOWN",
                    backend_ref=work_backend or current_backend,
                    reason_code=lifecycle_repo.KB_CREATE_RESULT_UNKNOWN,
                )
            if state in _ACTIVE_WORK_STATES or stage in _ACTIVE_KB_CREATE_STAGES:
                return result(
                    status="BLOCKED",
                    target=work_collection or kb_vector,
                    identity_source=(
                        "KB_CREATE" if work_collection else None
                    ),
                    outcome="UNKNOWN",
                    backend_ref=work_backend or current_backend,
                    reason_code=lifecycle_repo.KB_CREATE_IN_PROGRESS,
                )
            return result(
                status="BLOCKED",
                target=work_collection or kb_vector,
                identity_source=("KB_CREATE" if work_collection else None),
                outcome="UNKNOWN",
                backend_ref=work_backend or current_backend,
                reason_code=disposal_repo.ORIGINAL_TARGET_UNKNOWN,
            )

        if kb_vector:
            return result(
                status="READY",
                target=kb_vector,
                identity_source="KB_ROW",
                outcome="PRESENT",
                backend_ref=current_backend,
                checked_at=now,
            )

        # Historical KB with no persisted vector_store_id and no KB_CREATE
        # journal: only a positive probe of the deterministic name is
        # acceptable. A missing result (or an unreachable backend) stays
        # unknown — rolling upgrades may still have an old _create_kb in
        # flight, and an empty query cannot prove a late create will not land.
        name = _vector_store_name(kb_id)
        if self._vector_store is None:
            return result(
                status="BLOCKED",
                reason_code=disposal_repo.ORIGINAL_TARGET_UNKNOWN,
            )
        try:
            present = await self._vector_store.has_collection(name=name)
        except VectorStoreError:
            return result(
                status="BLOCKED",
                reason_code=disposal_repo.ORIGINAL_TARGET_UNKNOWN,
            )
        if present:
            return result(
                status="READY",
                target=name,
                identity_source="VERIFIED_LEGACY",
                outcome="PRESENT",
                backend_ref=current_backend,
                checked_at=now,
            )
        return result(
            status="BLOCKED",
            reason_code=disposal_repo.ORIGINAL_TARGET_UNKNOWN,
        )

    # ── vector disposal ─────────────────────────────────────────────────────

    async def apply_vector_disposal(
        self,
        *,
        tenant_id: str,
        command: dict[str, Any],
        item: dict[str, Any],
    ) -> None:
        kb_id = str(item["kb_id"])
        outcome = str(item.get("vector_create_outcome") or "UNKNOWN")
        target = str(item.get("vector_store_id") or "").strip() or None
        if outcome == "ABSENT":
            await self._mark_vector_done(tenant_id=tenant_id, kb_id=kb_id)
            return
        if not target or outcome == "UNKNOWN":
            await self._mark_vector_blocked(
                tenant_id=tenant_id,
                kb_id=kb_id,
                last_error=disposal_repo.ORIGINAL_TARGET_UNKNOWN,
            )
            return
        backend = str(item.get("vector_backend_ref") or "").strip() or None
        if backend and backend != disposal_repo.vector_backend_ref():
            await self._mark_vector_blocked(
                tenant_id=tenant_id,
                kb_id=kb_id,
                last_error=(
                    f"{disposal_repo.VECTOR_DISPOSAL_FAILED}: original vector "
                    "backend is not the current deployment"
                ),
            )
            return
        if self._vector_store is None:
            await self._mark_vector_blocked(
                tenant_id=tenant_id,
                kb_id=kb_id,
                last_error=(
                    f"{disposal_repo.VECTOR_DISPOSAL_FAILED}: vector store "
                    "is not configured"
                ),
            )
            return
        blocked = await self._purge_ready_reason(
            tenant_id=tenant_id, command=command, scope=str(command.get("scope"))
        )
        if blocked is not None:
            await self._mark_vector_blocked(
                tenant_id=tenant_id, kb_id=kb_id, last_error=blocked
            )
            return
        try:
            await self._vector_store.drop_collection(name=target)
            # A known target is only complete after the exact collection name
            # is no longer resolvable. Never infer completion from an empty
            # catalog or from a target that was never persisted.
            still_present = await self._vector_store.has_collection(name=target)
        except VectorStoreError as exc:
            await self._mark_vector_blocked(
                tenant_id=tenant_id,
                kb_id=kb_id,
                last_error=f"{disposal_repo.VECTOR_DISPOSAL_FAILED}: {exc}",
            )
            return
        if still_present:
            await self._mark_vector_blocked(
                tenant_id=tenant_id,
                kb_id=kb_id,
                last_error=(
                    f"{disposal_repo.VECTOR_DISPOSAL_FAILED}: collection "
                    f"{target} is still present"
                ),
            )
            return
        await self._mark_vector_done(tenant_id=tenant_id, kb_id=kb_id)

    async def _mark_vector_done(self, *, tenant_id: str, kb_id: str) -> None:
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                await disposal_repo.mark_vector_disposed_in_tx(
                    conn,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    checked_at=_utcnow(),
                )

    async def _mark_vector_blocked(
        self, *, tenant_id: str, kb_id: str, last_error: str
    ) -> None:
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                await disposal_repo.mark_vector_blocked_in_tx(
                    conn,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    last_error=last_error,
                    checked_at=_utcnow(),
                )

    # ── object disposal ─────────────────────────────────────────────────────

    async def apply_object_disposal(
        self,
        *,
        tenant_id: str,
        command: dict[str, Any],
        item: dict[str, Any],
    ) -> None:
        """Drive the version-aware object retirement state machine.

        Phase order is INVENTORY -> DELETE_DATA -> VERIFY_DATA ->
        DELETE_MARKERS -> FINAL_SCAN. A complete inventory is persisted
        before any delete; only a complete VERIFY_DATA that confirms content
        is empty advances to markers; the parent is DONE (and verified_at is
        written) only after a complete FINAL_SCAN proves the whole original
        scope empty. The old "Enabled/Suspended bucket is unsupported" reject
        is gone; the frozen backend/ownership/upload-quiescence checks and
        ``_purge_ready_reason`` still run first.
        """
        kb_id = str(item["kb_id"])
        prefix = str(item.get("object_prefix") or f"{kb_id}/")
        backend = str(item.get("storage_backend_ref") or "").strip() or None
        if backend and backend != disposal_repo.object_backend_ref():
            await self._mark_object_blocked(
                tenant_id=tenant_id,
                kb_id=kb_id,
                last_error=(
                    f"{disposal_repo.OBJECT_DISPOSAL_FAILED}: original object "
                    "backend is not the current deployment"
                ),
            )
            return
        if self._object_store is None:
            await self._mark_object_blocked(
                tenant_id=tenant_id,
                kb_id=kb_id,
                last_error=(
                    f"{disposal_repo.OBJECT_DISPOSAL_FAILED}: object store "
                    "is not configured"
                ),
            )
            return
        if not callable(
            getattr(self._object_store, "iter_owned_object_versions", None)
        ):
            await self._mark_object_blocked(
                tenant_id=tenant_id,
                kb_id=kb_id,
                last_error=(
                    f"{disposal_repo.OBJECT_DISPOSAL_FAILED}: object store "
                    "does not implement managed version inventory"
                ),
            )
            return
        blocked = await self._purge_ready_reason(
            tenant_id=tenant_id, command=command, scope=str(command.get("scope"))
        )
        if blocked is not None:
            await self._mark_object_blocked(
                tenant_id=tenant_id, kb_id=kb_id, last_error=blocked
            )
            return

        item_backend = backend or disposal_repo.object_backend_ref()
        bucket = disposal_repo.object_backend_bucket()
        store_bucket = getattr(self._object_store, "bucket", None)
        if (
            not bucket
            or not isinstance(store_bucket, str)
            or store_bucket != bucket
        ):
            await self._mark_object_blocked(
                tenant_id=tenant_id,
                kb_id=kb_id,
                last_error=(
                    f"{disposal_repo.OBJECT_DISPOSAL_FAILED}: stored object "
                    "backend/bucket does not match the current verified mapping"
                ),
            )
            return
        try:
            scope = object_version_scope(
                tenant_id=tenant_id,
                kb_id=kb_id,
                storage_backend_ref=item_backend,
                bucket=bucket,
                object_prefix=prefix,
            )
        except ValueError as exc:
            await self._mark_object_blocked(
                tenant_id=tenant_id,
                kb_id=kb_id,
                last_error=f"{disposal_repo.OBJECT_DISPOSAL_FAILED}: {exc}",
            )
            return

        phase = str(item.get("object_scan_phase") or "INVENTORY")
        if phase not in disposal_repo.OBJECT_SCAN_PHASES:
            await self._mark_object_blocked(
                tenant_id=tenant_id,
                kb_id=kb_id,
                last_error=(
                    f"{disposal_repo.OBJECT_DISPOSAL_FAILED}: unknown object "
                    f"scan phase {phase!r}"
                ),
            )
            return

        try:
            if phase == "COMPLETE":
                if item.get("object_verified_at") is None:
                    # Half-written state must not be trusted as complete.
                    phase = "INVENTORY"
                else:
                    await self._mark_object_done(
                        tenant_id=tenant_id, kb_id=kb_id
                    )
                    return

            if phase == "INVENTORY":
                result = await self._run_object_scan(
                    tenant_id=tenant_id,
                    command=command,
                    item=item,
                    scope=scope,
                    scan_kind="INVENTORY",
                )
                if result is None:
                    return
                item = result["item"]
                phase = str(item.get("object_scan_phase") or "DELETE_DATA")

            if phase == "DELETE_DATA":
                error = await self._delete_pending_object_versions(
                    tenant_id=tenant_id,
                    command=command,
                    item=item,
                    delete_kind="DATA",
                )
                if error is not None:
                    await self._mark_object_blocked(
                        tenant_id=tenant_id, kb_id=kb_id, last_error=error
                    )
                    return
                item = await self._reload_item(
                    tenant_id=tenant_id, kb_id=kb_id
                )
                handled, item, error = await self._run_verify_stage(
                    tenant_id=tenant_id,
                    command=command,
                    item=item,
                    scope=scope,
                )
                if not handled:
                    return
                if error is not None:
                    await self._mark_object_blocked(
                        tenant_id=tenant_id, kb_id=kb_id, last_error=error
                    )
                    return
                if (
                    str(item.get("object_scan_phase") or "")
                    == "DELETE_MARKERS"
                ):
                    marker_error = await self._delete_pending_object_versions(
                        tenant_id=tenant_id,
                        command=command,
                        item=item,
                        delete_kind="MARKER",
                    )
                    if marker_error is not None:
                        await self._mark_object_blocked(
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            last_error=marker_error,
                        )
                return

            if phase == "VERIFY_DATA":
                handled, item, error = await self._run_verify_stage(
                    tenant_id=tenant_id,
                    command=command,
                    item=item,
                    scope=scope,
                )
                if not handled:
                    return
                if error is not None:
                    await self._mark_object_blocked(
                        tenant_id=tenant_id, kb_id=kb_id, last_error=error
                    )
                    return
                if (
                    str(item.get("object_scan_phase") or "")
                    == "DELETE_MARKERS"
                ):
                    marker_error = await self._delete_pending_object_versions(
                        tenant_id=tenant_id,
                        command=command,
                        item=item,
                        delete_kind="MARKER",
                    )
                    if marker_error is not None:
                        await self._mark_object_blocked(
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            last_error=marker_error,
                        )
                return

            if phase == "DELETE_MARKERS":
                error = await self._delete_pending_object_versions(
                    tenant_id=tenant_id,
                    command=command,
                    item=item,
                    delete_kind="MARKER",
                )
                if error is not None:
                    await self._mark_object_blocked(
                        tenant_id=tenant_id, kb_id=kb_id, last_error=error
                    )
                    return
                item = await self._reload_item(
                    tenant_id=tenant_id, kb_id=kb_id
                )
                result = await self._run_object_scan(
                    tenant_id=tenant_id,
                    command=command,
                    item=item,
                    scope=scope,
                    scan_kind="FINAL_SCAN",
                )
                if result is None:
                    return
                error = self._object_scan_conflict(result)
                if error is None:
                    error = self._object_scan_blocked_error(result)
                if error is not None:
                    await self._mark_object_blocked(
                        tenant_id=tenant_id, kb_id=kb_id, last_error=error
                    )
                    return
                if result.get("complete"):
                    await self._mark_object_done(
                        tenant_id=tenant_id, kb_id=kb_id
                    )
                return

            if phase == "FINAL_SCAN":
                result = await self._run_object_scan(
                    tenant_id=tenant_id,
                    command=command,
                    item=item,
                    scope=scope,
                    scan_kind="FINAL_SCAN",
                )
                if result is None:
                    return
                error = self._object_scan_conflict(result)
                if error is None:
                    error = self._object_scan_blocked_error(result)
                if error is not None:
                    await self._mark_object_blocked(
                        tenant_id=tenant_id, kb_id=kb_id, last_error=error
                    )
                    return
                if result.get("complete"):
                    await self._mark_object_done(
                        tenant_id=tenant_id, kb_id=kb_id
                    )
                return
        except disposal_repo.StaleObjectScanError:
            # Another close worker started a newer complete scan; it owns the
            # generation. Do not record this scan's partial observations.
            return
        except disposal_repo.ObjectVersionIdentityConflictError as exc:
            await self._mark_object_blocked(
                tenant_id=tenant_id,
                kb_id=kb_id,
                last_error=(
                    f"{disposal_repo.OBJECT_DISPOSAL_FAILED}: object version "
                    f"identity conflict: {exc}"
                ),
            )
            return
        except (ObjectStoreError, ValueError, LookupError) as exc:
            await self._mark_object_blocked(
                tenant_id=tenant_id,
                kb_id=kb_id,
                last_error=f"{disposal_repo.OBJECT_DISPOSAL_FAILED}: {exc}",
            )
            return

    async def _run_verify_stage(
        self,
        *,
        tenant_id: str,
        command: dict[str, Any],
        item: dict[str, Any],
        scope: dict[str, str],
    ) -> tuple[bool, dict[str, Any], str | None]:
        """Run one complete VERIFY_DATA generation.

        Returns ``(handled, updated_item, error)``. ``handled=False`` means a
        competing worker owns the newer generation; nothing else may be done.
        """
        result = await self._run_object_scan(
            tenant_id=tenant_id,
            command=command,
            item=item,
            scope=scope,
            scan_kind="VERIFY_DATA",
        )
        if result is None:
            return False, item, None
        conflict = self._object_scan_conflict(result)
        if conflict is not None:
            return True, result["item"], conflict
        blocked = self._object_scan_blocked_error(result)
        if blocked is not None:
            return True, result["item"], blocked
        return True, result["item"], None

    @staticmethod
    def _object_scan_blocked_error(result: dict[str, Any]) -> str | None:
        """Keep a failed child version visible instead of clearing its error."""
        blocked = int(result.get("blocked") or 0)
        if blocked <= 0:
            return None
        message = (
            f"{disposal_repo.OBJECT_DISPOSAL_FAILED}: {blocked} object "
            "version(s) are blocked"
        )
        prefix = f"{disposal_repo.OBJECT_DISPOSAL_FAILED}: "
        details = []
        for value in result.get("blocked_errors") or []:
            detail = str(value).strip()
            if detail.startswith(prefix):
                detail = detail[len(prefix):].strip()
            if detail:
                details.append(detail)
        if details:
            message += ": " + "; ".join(details[:3])
        return message

    @staticmethod
    def _object_scan_conflict(result: dict[str, Any]) -> str | None:
        """Report a DELETED identity observed again instead of resurrecting it."""
        reappeared = int(result.get("reappeared") or 0)
        if reappeared <= 0:
            return None
        return (
            f"{disposal_repo.OBJECT_DISPOSAL_FAILED}: {reappeared} object "
            "version(s) reappeared after verified deletion; original writes "
            "may not be quiescent"
        )

    async def _run_object_scan(
        self,
        *,
        tenant_id: str,
        command: dict[str, Any],
        item: dict[str, Any],
        scope: dict[str, str],
        scan_kind: str,
    ) -> dict[str, Any] | None:
        """Begin one complete scan generation, stream all versions, complete.

        At most 100 observed versions are persisted per short transaction.
        The SDK stream is consumed lazily; any enumeration error propagates
        (the caller keeps the phase incomplete) and a retry starts a new
        generation from the full range start.
        """
        command_id = str(command["command_id"])
        kb_id = str(item["kb_id"])
        expected_generation = int(item.get("object_scan_generation") or 0)
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                started = await disposal_repo.begin_object_scan_in_tx(
                    conn,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    command_id=command_id,
                    expected_generation=expected_generation,
                    scan_kind=scan_kind,
                )
        if started is None:
            return None
        generation = int(started["object_scan_generation"])

        batch: list[dict[str, str]] = []
        async for bucket, object_key, version_kind, version_id in (
            self._object_store.iter_owned_object_versions(scope)
        ):
            batch.append(
                {
                    "storage_backend_ref": scope["storage_backend_ref"],
                    "bucket": bucket,
                    "object_key": object_key,
                    "version_kind": version_kind,
                    "object_version_id": version_id,
                }
            )
            if len(batch) >= 100:
                await self._store_object_version_batch(
                    tenant_id=tenant_id,
                    command_id=command_id,
                    kb_id=kb_id,
                    generation=generation,
                    batch=batch,
                )
                batch = []
        if batch:
            await self._store_object_version_batch(
                tenant_id=tenant_id,
                command_id=command_id,
                kb_id=kb_id,
                generation=generation,
                batch=batch,
            )

        async with self._pool.acquire() as conn:
            async with conn.transaction():
                return await disposal_repo.complete_object_scan_in_tx(
                    conn,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    command_id=command_id,
                    generation=generation,
                    scan_kind=scan_kind,
                )

    async def _store_object_version_batch(
        self,
        *,
        tenant_id: str,
        command_id: str,
        kb_id: str,
        generation: int,
        batch: list[dict[str, str]],
    ) -> None:
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                await disposal_repo.upsert_object_version_items_in_tx(
                    conn,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    command_id=command_id,
                    generation=generation,
                    entries=batch,
                )

    async def _delete_pending_object_versions(
        self,
        *,
        tenant_id: str,
        command: dict[str, Any],
        item: dict[str, Any],
        delete_kind: str,
    ) -> str | None:
        """Delete every PENDING content/marker batch; return a real error.

        Uses exact persisted version identities. Success only writes
        DELETE_ACKED; a failure marks that child BLOCKED and stops the
        current stage (a later retry entry explicitly CASes BLOCKED back to
        PENDING). ACKED rows are never re-selected by the pending query.
        """
        command_id = str(command["command_id"])
        kb_id = str(item["kb_id"])
        while True:
            async with self._pool.acquire() as conn:
                rows = await disposal_repo.list_pending_object_versions(
                    conn,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    command_id=command_id,
                    delete_kind=delete_kind,
                    limit=100,
                )
            if not rows:
                return None
            for row in rows:
                ref = {
                    key: row.get(key)
                    for key in (
                        "tenant_id",
                        "kb_id",
                        "storage_backend_ref",
                        "bucket",
                        "object_key",
                        "version_kind",
                        "object_version_id",
                    )
                }
                try:
                    await self._object_store.delete_owned_object_version(ref)
                except Exception as exc:  # noqa: BLE001 — persist real error
                    error = f"{disposal_repo.OBJECT_DISPOSAL_FAILED}: {exc}"
                    await self._mark_object_version_result(
                        tenant_id=tenant_id,
                        command_id=command_id,
                        kb_id=kb_id,
                        row=row,
                        result="BLOCKED",
                        last_error=error,
                    )
                    return error
                marked = await self._mark_object_version_result(
                    tenant_id=tenant_id,
                    command_id=command_id,
                    kb_id=kb_id,
                    row=row,
                    result="DELETE_ACKED",
                    last_error=None,
                )
                if marked is None:
                    raise disposal_repo.StaleObjectScanError(
                        "object version row changed during delete"
                    )

    async def _mark_object_version_result(
        self,
        *,
        tenant_id: str,
        command_id: str,
        kb_id: str,
        row: dict[str, Any],
        result: str,
        last_error: str | None,
    ) -> dict[str, Any] | None:
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                return await disposal_repo.mark_object_version_result_in_tx(
                    conn,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    command_id=command_id,
                    row_id=str(row["id"]),
                    expected_phase="PENDING",
                    result=result,
                    last_error=last_error,
                )

    async def _mark_object_done(self, *, tenant_id: str, kb_id: str) -> None:
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                await disposal_repo.mark_object_disposed_in_tx(
                    conn, tenant_id=tenant_id, kb_id=kb_id
                )

    async def _mark_object_blocked(
        self, *, tenant_id: str, kb_id: str, last_error: str
    ) -> None:
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                await disposal_repo.mark_object_blocked_in_tx(
                    conn,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    last_error=last_error,
                )

    async def _purge_ready_reason(
        self, *, tenant_id: str, command: dict[str, Any], scope: str
    ) -> str | None:
        async with self._pool.acquire() as conn:
            fence = await lifecycle_repo.get_tenant_fence(
                conn, tenant_id=tenant_id, scope_key=scope
            )
        if fence is None or str(fence.get("state") or "") != "CLOSING":
            return lifecycle_repo.TENANT_NOT_FENCED
        if str(fence.get("close_operation_id") or "") != str(
            command.get("operation_id") or ""
        ):
            return lifecycle_repo.TENANT_CLOSE_MISMATCH
        if str(fence.get("disposition") or "") != "PURGE":
            return lifecycle_repo.DISPOSITION_MISMATCH
        retention_until = _as_utc(fence.get("retention_until"))
        if retention_until is not None and retention_until > _utcnow():
            return lifecycle_repo.RETENTION_PERIOD_ACTIVE
        reason = await self._drain_state(
            tenant_id=tenant_id,
            scope=scope,
            operation_id=str(command.get("operation_id") or ""),
            command_id=str(command.get("command_id") or ""),
        )
        if reason is None:
            return None
        return str(reason.get("reason_code") or lifecycle_repo.DEPENDENCIES_NOT_DRAINED)

    # ── finalize / worker ───────────────────────────────────────────────────

    async def _finalize(
        self,
        *,
        tenant_id: str,
        command_id: str,
        observation: dict[str, Any],
    ) -> dict[str, Any] | None:
        items = observation.get("items") or []
        result_ref = f"kb-dispose:{tenant_id}:{command_id}"
        if observation.get("has_conflict"):
            return await self._set_command(
                command_id,
                phase="REVIEW",
                owner_phase="REVIEW",
                reason_code=disposal_repo.ORIGINAL_TARGET_CONFLICT,
                reason_message=(
                    "original KB row and KB_CREATE target conflict; source "
                    "data is kept"
                ),
                retryable=False,
                result_ref=result_ref,
            )
        if observation.get("has_unresolved"):
            reason = self._first_error(
                observation.get("unresolved") or [],
                default=disposal_repo.ORIGINAL_TARGET_UNKNOWN,
            )
            return await self._set_command(
                command_id,
                phase="BLOCKED",
                owner_phase="WAIT_KB_CREATE",
                reason_code=reason,
                reason_message=(
                    "an original collection target is not yet confirmed; "
                    "source data is kept"
                ),
                retryable=True,
                result_ref=result_ref,
            )
        if observation.get("has_blocked"):
            reason = self._first_error(
                observation.get("blocked") or [],
                default=self._phase_error(items),
            )
            retryable = reason not in (
                disposal_repo.OBJECT_VERSION_RETIREMENT_UNSUPPORTED,
                lifecycle_repo.RETENTION_UNSUPPORTED,
            )
            return await self._set_command(
                command_id,
                phase="BLOCKED",
                owner_phase="DISPOSAL_BLOCKED",
                reason_code=reason,
                reason_message=(
                    "KB disposal step failed; per-KB phases are retained for "
                    "the next retry"
                ),
                retryable=retryable,
                result_ref=result_ref,
            )
        if observation.get("all_done") and len(items) > 0:
            return await self._set_command(
                command_id,
                phase="SUCCEEDED",
                effect="RETIRED",
                owner_phase="RETIRED",
                reason_code="",
                reason_message="KB catalog, vectors and objects retired",
                retryable=False,
                result_ref=result_ref,
            )
        return await self._set_command(
            command_id,
            phase="RUNNING",
            owner_phase="DISPOSING",
            reason_code="",
            reason_message="disposal in progress",
            retryable=True,
            result_ref=result_ref,
        )

    @staticmethod
    def _first_error(items: list[dict[str, Any]], *, default: str) -> str:
        for item in items:
            error = str(item.get("last_error") or "")
            if not error:
                continue
            return error.split(":", 1)[0].strip() or default
        return default

    @staticmethod
    def _phase_error(items: list[dict[str, Any]]) -> str:
        for item in items:
            phases = {
                "catalog": str(item.get("catalog_phase") or ""),
                "vector": str(item.get("vector_phase") or ""),
                "object": str(item.get("object_phase") or ""),
            }
            if phases["catalog"] == "BLOCKED":
                return disposal_repo.CATALOG_DISPOSAL_FAILED
            if phases["vector"] == "BLOCKED":
                return disposal_repo.VECTOR_DISPOSAL_FAILED
            if phases["object"] == "BLOCKED":
                return disposal_repo.OBJECT_DISPOSAL_FAILED
        return disposal_repo.ORIGINAL_TARGET_UNKNOWN

    async def reconcile_disposals(self) -> int:
        """Advance accepted DisposeTenantKB commands (periodic worker)."""
        if self._pool is None:
            return 0
        async with self._pool.acquire() as conn:
            commands = await disposal_repo.list_active_dispose_commands(conn)
        advanced = 0
        for command in commands:
            try:
                await self.process(
                    tenant_id=str(command["tenant_id"]),
                    command_id=str(command["command_id"]),
                )
                advanced += 1
            except Exception:  # noqa: BLE001 — one tenant must not stop others
                logger.exception(
                    "KB disposal: failed to advance command %s",
                    command.get("command_id"),
                )
        return advanced

    async def get_disposal_result(
        self, *, tenant_id: str, command_id: str
    ) -> dict[str, Any] | None:
        if self._pool is None:
            return None
        async with self._pool.acquire() as conn:
            return await disposal_repo.get_disposal_result(
                conn, tenant_id=tenant_id, command_id=command_id
            )
