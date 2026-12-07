"""KB tenant lifecycle service (S3-KB-CONTROL).

Implements the trusted governance:tenant-space surface:
  CheckTenantKBDisposition, FenceTenantKB, DrainTenantKB, DisposeTenantKB,
  GetComponentCommand.

The service owns the stop-write/gate/precheck/drain entry points and hands
DisposeTenantKB to the S3-KB-DATA catalog/vector/object disposal core
(``app.services.kb_disposal``). It never reports RETIRED itself.

External calls (Milvus has_collection, object listing) never run inside a DB
transaction. All acceptance/gate writes run on the caller's connection and
transaction.
"""
from __future__ import annotations

import hashlib
import json
import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import grpc
from google.protobuf.json_format import MessageToDict
from google.protobuf.timestamp_pb2 import Timestamp

from app.core.config import settings
from app.generated.kb.v1 import tenant_lifecycle_pb2 as lp_pb
from app.generated.kb.v1 import tenant_lifecycle_pb2_grpc as lp_grpc
from app.object_store import (
    RustfsObjectStore,
    get_default_object_store,
)
from app.repositories import kb_disposal as disposal_repo
from app.repositories import tenant_lifecycle as repo
from app.services.kb_disposal import KBDisposalService, object_version_scope
from app.vector_store import (
    MilvusVectorStore,
    VectorStoreError,
    get_default_vector_store,
)

logger = logging.getLogger(__name__)

_PHASE_TO_PROTO = {
    "ACCEPTED": lp_pb.COMPONENT_PHASE_ACCEPTED,
    "RUNNING": lp_pb.COMPONENT_PHASE_RUNNING,
    "SUCCEEDED": lp_pb.COMPONENT_PHASE_SUCCEEDED,
    "BLOCKED": lp_pb.COMPONENT_PHASE_BLOCKED,
    "REVIEW": lp_pb.COMPONENT_PHASE_REVIEW,
    "CANCELLED": lp_pb.COMPONENT_PHASE_CANCELLED,
    "TERMINATED": lp_pb.COMPONENT_PHASE_TERMINATED,
}
_EFFECT_TO_PROTO = {
    "PREPARED": lp_pb.COMPONENT_EFFECT_PREPARED,
    "FENCED": lp_pb.COMPONENT_EFFECT_FENCED,
    "DRAINED": lp_pb.COMPONENT_EFFECT_DRAINED,
    "RETAINED": lp_pb.COMPONENT_EFFECT_RETAINED,
    "RETIRED": lp_pb.COMPONENT_EFFECT_RETIRED,
    "SETTLED": lp_pb.COMPONENT_EFFECT_SETTLED,
}
_DISPOSITION_TO_NAME = {
    lp_pb.DATA_DISPOSITION_RETAIN: "RETAIN",
    lp_pb.DATA_DISPOSITION_PURGE: "PURGE",
}
_ACTIVE_WORK_STATES = frozenset({"ACCEPTED", "RUNNING", "CLOSING"})
_KB_CREATE_OPEN_STAGES = frozenset(
    {"DIMENSION_PROBE", "CREATE_DISPATCHING", "CREATE_UNKNOWN", "COLLECTION_PRESENT"}
)


def _vector_store_name(kb_id: str) -> str:
    """Same deterministic collection rule as CreateKB (grpc_server)."""
    return f"kb_{kb_id.replace('-', '')}"


def _ts(value: datetime | str | None) -> Timestamp:
    ts = Timestamp()
    if value is None:
        return ts
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    ts.FromDatetime(value)
    return ts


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


def _result_pb(row: dict[str, Any]) -> lp_pb.TenantComponentResult:
    phase = _PHASE_TO_PROTO.get(str(row.get("phase") or ""), lp_pb.COMPONENT_PHASE_UNSPECIFIED)
    result = lp_pb.TenantComponentResult(
        command_id=str(row.get("command_id") or ""),
        resource_tenant_id=str(row.get("tenant_id") or ""),
        phase=phase,
        reason_code=str(row.get("reason_code") or ""),
        reason_message=str(row.get("reason_message") or ""),
        retryable=bool(row.get("retryable")),
        observed_at=_ts(row.get("observed_at")),
    )
    if row.get("owner_phase"):
        result.owner_phase = str(row["owner_phase"])
    if row.get("effect") in _EFFECT_TO_PROTO:
        result.effect = _EFFECT_TO_PROTO[str(row["effect"])]
    if row.get("result_ref"):
        result.result_ref = str(row["result_ref"])
    if result.retryable and phase in (
        lp_pb.COMPONENT_PHASE_ACCEPTED,
        lp_pb.COMPONENT_PHASE_RUNNING,
        lp_pb.COMPONENT_PHASE_BLOCKED,
        lp_pb.COMPONENT_PHASE_REVIEW,
    ):
        result.retry_after_seconds = 30
    return result


def _abort_for_error(context: Any, exc: Exception) -> None:
    if isinstance(exc, repo.ScopeKeyMismatchError):
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, exc.reason_code)
    elif isinstance(exc, repo.DispositionMismatchError):
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, exc.reason_code)
    elif isinstance(exc, repo.CommandFingerprintMismatchError):
        context.abort(grpc.StatusCode.ALREADY_EXISTS, exc.reason_code)
    elif isinstance(exc, (
        repo.TenantNotFencedError,
        repo.TenantCloseMismatchError,
        repo.TenantClosedError,
    )):
        context.abort(grpc.StatusCode.FAILED_PRECONDITION, exc.reason_code)
    elif isinstance(exc, ValueError):
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
    else:
        logger.exception("tenant lifecycle RPC failed")
        context.abort(grpc.StatusCode.INTERNAL, "TENANT_LIFECYCLE_INTERNAL")


def _command_snapshot(command: Any, action: str) -> dict[str, Any]:
    """Validate a TenantComponentCommand and build its immutable snapshot."""
    resource_tenant_id = str(command.resource_tenant_id or "")
    command_id = str(command.command_id or "")
    operation_id = str(command.operation_id or "")
    component = str(command.component_code or "")
    scope = str(command.scope_key or "")

    if not resource_tenant_id:
        raise ValueError("resource_tenant_id is required")
    try:
        uuid.UUID(resource_tenant_id)
    except ValueError as exc:
        raise ValueError("resource_tenant_id must be a valid UUID") from exc
    if not command_id:
        raise ValueError("command_id is required")
    try:
        uuid.UUID(command_id)
    except ValueError as exc:
        raise ValueError("command_id must be a valid UUID") from exc
    if not operation_id:
        raise ValueError("operation_id is required")
    try:
        uuid.UUID(operation_id)
    except ValueError as exc:
        raise ValueError("operation_id must be a valid UUID") from exc
    if component != repo.KB_COMPONENT_CODE:
        raise ValueError(
            f"component_code must be {repo.KB_COMPONENT_CODE!r} for this service"
        )
    if not scope:
        raise ValueError("scope_key is required")
    if scope != repo.tenant_scope_key():
        raise repo.ScopeKeyMismatchError(
            f"scope_key {scope!r} does not match the KB deployment scope "
            f"{repo.tenant_scope_key()!r}"
        )

    disposition: str | None = None
    if command.HasField("disposition"):
        disposition = _DISPOSITION_TO_NAME.get(command.disposition)
        if disposition is None:
            raise repo.DispositionMismatchError(
                "disposition must be RETAIN or PURGE for lifecycle commands"
            )
    if not disposition:
        raise repo.DispositionMismatchError(
            f"{action} requires an explicit RETAIN or PURGE disposition"
        )

    retention_ref = (
        command.retention_ref if command.HasField("retention_ref") else None
    )
    retention_until = None
    if command.HasField("retention_until"):
        retention_until = command.retention_until.ToDatetime(tzinfo=timezone.utc)

    payload = MessageToDict(
        command,
        preserving_proto_field_name=True,
    )
    payload_bytes = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), default=str
    ).encode("utf-8")
    fingerprint = hashlib.sha256(
        b"kb-tenant-lifecycle-v1\n" + payload_bytes
    ).digest()

    return {
        "command_id": command_id,
        "tenant_id": resource_tenant_id,
        "scope_key": scope,
        "operation_id": operation_id,
        "component_code": component,
        "action": action,
        "input_fingerprint": fingerprint,
        "request_payload": payload,
        "disposition": disposition,
        "retention_ref": retention_ref,
        "retention_until": retention_until,
    }


class TenantLifecycleService:
    """Business implementation behind TenantKBLifecycleService."""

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
        # S3-KB-DATA: real catalog/vector/object disposal core behind
        # DisposeTenantKB. It shares this service's pool and owner clients.
        self._disposal = KBDisposalService(
            pool=pool,
            vector_store=self._vector_store,
            object_store=self._object_store,
            session_cache=session_cache,
        )

    # ── upload quiescence ───────────────────────────────────────────────────

    @staticmethod
    def _upload_close_config() -> tuple[bool, int, float]:
        ttl = max(0, int(settings.kb_upload_close_legacy_max_ttl_seconds or 0))
        duration = max(
            0.0, float(settings.kb_upload_close_max_request_duration_seconds or 0.0)
        )
        verified = bool(settings.kb_upload_close_max_request_duration_verified)
        return (ttl > 0 and duration > 0 and verified), ttl, duration

    def _upload_deadline(
        self,
        *,
        fence: dict[str, Any],
        uploads: list[dict[str, Any]],
        ttl: int,
        duration: float,
    ) -> datetime:
        fenced_at = _as_utc(fence.get("fenced_at")) or _utcnow()
        latest = fenced_at + timedelta(seconds=ttl)
        for issue in uploads:
            expires = _as_utc(issue.get("expires_at"))
            if expires is not None and expires > latest:
                latest = expires
        return latest + timedelta(seconds=duration)

    # ── CheckTenantKBDisposition ────────────────────────────────────────────

    async def check_disposition(
        self,
        *,
        resource_tenant_id: str,
        scope_key: str,
        disposition: int,
        retention_ref: str | None = None,
    ) -> lp_pb.CheckTenantKBDispositionResponse:
        del retention_ref  # RETAIN needs a real archive delivery; none exists yet.
        checked_at = _utcnow()
        if not resource_tenant_id:
            raise ValueError("resource_tenant_id is required")
        try:
            uuid.UUID(resource_tenant_id)
        except ValueError as exc:
            raise ValueError("resource_tenant_id must be a valid UUID") from exc
        disposition_name = _DISPOSITION_TO_NAME.get(disposition)
        if disposition_name is None:
            raise ValueError("disposition must be RETAIN or PURGE")
        if not scope_key:
            raise ValueError("scope_key is required")
        if scope_key != repo.tenant_scope_key():
            return lp_pb.CheckTenantKBDispositionResponse(
                supported=False,
                reason_code=repo.SCOPE_KEY_MISMATCH,
                asset_count=0,
                unknown=False,
                checked_at=_ts(checked_at),
            )
        if self._pool is None:
            return lp_pb.CheckTenantKBDispositionResponse(
                supported=False,
                reason_code="OWNER_QUERY_UNAVAILABLE",
                asset_count=0,
                unknown=True,
                checked_at=_ts(checked_at),
            )

        try:
            async with self._pool.acquire() as conn:
                kbs = await repo.list_kbs_for_disposition(
                    conn, tenant_id=resource_tenant_id
                )
                docs_count = await repo.count_documents_for_disposition(
                    conn, tenant_id=resource_tenant_id
                )
                works = await repo.list_tenant_work(
                    conn, tenant_id=resource_tenant_id
                )
                issues = await repo.list_pending_upload_issues(
                    conn, tenant_id=resource_tenant_id
                )
                items = await disposal_repo.list_disposal_items(
                    conn, tenant_id=resource_tenant_id
                )
        except Exception:  # noqa: BLE001 — owner query unknown, never empty
            logger.exception(
                "tenant lifecycle: KB disposition inventory failed for %s",
                resource_tenant_id,
            )
            return lp_pb.CheckTenantKBDispositionResponse(
                supported=False,
                reason_code="OWNER_QUERY_UNAVAILABLE",
                asset_count=0,
                unknown=True,
                checked_at=_ts(checked_at),
            )

        work_by_kb = {
            str(w.get("kb_id")): w
            for w in works
            if str(w.get("kind") or "") == "KB_CREATE" and w.get("kb_id")
        }
        active_work = [
            w for w in works if str(w.get("state") or "") in _ACTIVE_WORK_STATES
        ]

        asset_count = (
            len(kbs) + int(docs_count) + len(issues) + len(active_work) + len(items)
        )
        unknown = False
        reason_code = ""

        def mark_unknown(code: str) -> None:
            nonlocal unknown, reason_code
            unknown = True
            if not reason_code:
                reason_code = code

        if self._vector_store is None or self._object_store is None:
            mark_unknown(repo.ORIGINAL_TARGET_UNKNOWN)

        for kb in kbs:
            kb_id = str(kb["id"])
            vector_store_id = str(kb.get("vector_store_id") or "")
            work = work_by_kb.get(kb_id)
            target = ""
            legacy_target = False
            if vector_store_id.startswith("kb_"):
                target = vector_store_id
            elif work is not None and str(work.get("create_outcome") or "") == "PRESENT":
                # Historical Core vector-store id, but the new KB_CREATE
                # journal has the verified Milvus target.
                target = str(work.get("collection_name") or "")
            elif vector_store_id:
                # A non-Milvus (historical Core) vector_store_id cannot be
                # confirmed on this deployment's backend. Do not treat it as
                # a confirmed absent target.
                mark_unknown(repo.ORIGINAL_TARGET_UNKNOWN)
            elif work is not None:
                outcome = str(work.get("create_outcome") or "")
                stage = str(work.get("create_stage") or "")
                if outcome == "PRESENT":
                    target = str(work.get("collection_name") or "")
                elif outcome == "ABSENT" or stage == "CANCELLED_BEFORE_CREATE":
                    target = ""
                else:
                    mark_unknown(repo.ORIGINAL_TARGET_UNKNOWN)
            else:
                # Historical KB predating the KB_CREATE journal. Resolve only
                # by the original KB id + verified deployment backend + the
                # deterministic collection name.
                target = _vector_store_name(kb_id)
                legacy_target = True

            if target and self._vector_store is not None:
                try:
                    present = await self._vector_store.has_collection(name=target)
                except VectorStoreError:
                    mark_unknown(repo.ORIGINAL_TARGET_UNKNOWN)
                else:
                    if present:
                        asset_count += 1
                    elif legacy_target:
                        # Rolling upgrades may still have an old _create_kb
                        # process in flight. A single absent probe is not
                        # enough to declare a historical target absent.
                        mark_unknown(repo.ORIGINAL_TARGET_UNKNOWN)

        # KB_CREATE targets whose KB row is no longer visible still count as
        # historical assets; never treat a missing catalog row as empty.
        kb_ids = {str(kb["id"]) for kb in kbs}
        for work in works:
            if str(work.get("kind") or "") != "KB_CREATE":
                continue
            if str(work.get("kb_id")) in kb_ids:
                continue
            outcome = str(work.get("create_outcome") or "")
            if outcome == "PRESENT":
                target = str(work.get("collection_name") or "")
                if target and self._vector_store is not None:
                    try:
                        if await self._vector_store.has_collection(name=target):
                            asset_count += 1
                    except VectorStoreError:
                        mark_unknown(repo.ORIGINAL_TARGET_UNKNOWN)
            elif outcome == "UNKNOWN":
                mark_unknown(repo.ORIGINAL_TARGET_UNKNOWN)

        # Existing disposal records (including ordinary DeleteKB history that
        # predates this close) are part of the inventory. An unresolved target
        # or an identity conflict is never folded into "empty".
        for item in items:
            if (
                str(item.get("vector_create_outcome") or "") == "UNKNOWN"
                or not item.get("vector_identity_source")
            ):
                mark_unknown(repo.ORIGINAL_TARGET_UNKNOWN)
            if disposal_repo.ORIGINAL_TARGET_CONFLICT in str(
                item.get("last_error") or ""
            ):
                mark_unknown(disposal_repo.ORIGINAL_TARGET_CONFLICT)

        # A create that was confirmed cancelled/absent with no KB row never
        # exposed a collection or upload; it does not count as object history.
        work_requires_upload_bound = any(
            not (
                str(w.get("kind") or "") == "KB_CREATE"
                and (
                    str(w.get("create_outcome") or "") == "ABSENT"
                    or str(w.get("create_stage") or "")
                    == "CANCELLED_BEFORE_CREATE"
                )
            )
            for w in works
        )
        has_upload_capable_asset = bool(
            kbs or int(docs_count) > 0 or issues or items or work_requires_upload_bound
        )

        # Complete version inventory of every trusted original KB scope.
        # An Enabled/Suspended bucket is only a storage mode: the retirement
        # adapter now enumerates and deletes exact versions/markers, so the
        # old "bucket versioning state = unsupported" rejection is gone.
        # This precheck stays read-only (no command/parent/child/generation
        # writes) and reports unknown on any enumeration/completeness error.
        version_retirement_capability_missing = False
        found_object_versions = False
        delete_capable = True
        if self._object_store is not None:
            bucket = getattr(self._object_store, "bucket", None)
            current_backend = disposal_repo.object_backend_ref()
            enumerator = getattr(
                self._object_store, "iter_owned_object_versions", None
            )
            delete_capable = callable(
                getattr(
                    self._object_store, "delete_owned_object_version", None
                )
            )
            if enumerator is None:
                # Cannot prove the scope empty without a complete inventory.
                version_retirement_capability_missing = True
            elif (
                not isinstance(bucket, str)
                or not bucket
                or disposal_repo.object_backend_bucket() != bucket
            ):
                mark_unknown(repo.ORIGINAL_TARGET_UNKNOWN)
            else:
                scopes: dict[str, str] = {}
                for kb in kbs:
                    kb_id = str(kb["id"])
                    scopes[kb_id] = f"{kb_id}/"
                for work in works:
                    if str(work.get("kind") or "") != "KB_CREATE":
                        continue
                    kb_id = str(work.get("kb_id") or "")
                    if not kb_id:
                        continue
                    # A create confirmed cancelled/absent without exposing a
                    # collection or upload gets no invented object history.
                    if (
                        str(work.get("create_outcome") or "") == "ABSENT"
                        or str(work.get("create_stage") or "")
                        == "CANCELLED_BEFORE_CREATE"
                    ):
                        continue
                    scopes.setdefault(kb_id, f"{kb_id}/")
                for issue in issues:
                    kb_id = str(issue.get("kb_id") or "")
                    if kb_id:
                        scopes.setdefault(kb_id, f"{kb_id}/")
                for item in items:
                    kb_id = str(item.get("kb_id") or "")
                    if not kb_id:
                        mark_unknown(repo.ORIGINAL_TARGET_UNKNOWN)
                        continue
                    item_backend = str(item.get("storage_backend_ref") or "")
                    if item_backend and item_backend != current_backend:
                        # The persisted target belongs to another verified
                        # deployment mapping; this process cannot prove it.
                        mark_unknown(repo.ORIGINAL_TARGET_UNKNOWN)
                        continue
                    prefix = str(item.get("object_prefix") or f"{kb_id}/")
                    if prefix != f"{kb_id}/":
                        mark_unknown(repo.ORIGINAL_TARGET_UNKNOWN)
                        continue
                    scopes.setdefault(kb_id, prefix)

                for kb_id, prefix in scopes.items():
                    try:
                        scope = object_version_scope(
                            tenant_id=resource_tenant_id,
                            kb_id=kb_id,
                            storage_backend_ref=current_backend,
                            bucket=bucket,
                            object_prefix=prefix,
                        )
                    except ValueError:
                        mark_unknown(repo.ORIGINAL_TARGET_UNKNOWN)
                        continue
                    logical_keys: set[str] = set()
                    try:
                        async for (
                            _bucket,
                            object_key,
                            _version_kind,
                            _object_version_id,
                        ) in enumerator(scope):
                            logical_keys.add(object_key)
                    except Exception:  # noqa: BLE001 — owner enumeration unknown
                        logger.exception(
                            "tenant lifecycle: object version inventory failed "
                            "for tenant=%s kb=%s",
                            resource_tenant_id,
                            kb_id,
                        )
                        mark_unknown(repo.ORIGINAL_TARGET_UNKNOWN)
                    else:
                        # asset_count stays the logical asset count: several
                        # versions under one key are one object, while a
                        # marker-only key is never counted as empty.
                        asset_count += len(logical_keys)
                        if logical_keys:
                            found_object_versions = True

        if unknown:
            return lp_pb.CheckTenantKBDispositionResponse(
                supported=False,
                reason_code=reason_code or repo.ORIGINAL_TARGET_UNKNOWN,
                asset_count=asset_count,
                unknown=True,
                checked_at=_ts(checked_at),
            )
        if (
            (
                version_retirement_capability_missing
                or (found_object_versions and not delete_capable)
            )
            and disposition_name == "PURGE"
        ):
            return lp_pb.CheckTenantKBDispositionResponse(
                supported=False,
                reason_code=(
                    disposal_repo.OBJECT_VERSION_RETIREMENT_UNSUPPORTED
                ),
                asset_count=asset_count,
                unknown=False,
                checked_at=_ts(checked_at),
            )

        if disposition_name == "RETAIN":
            supported = asset_count == 0
            reason = "" if supported else repo.RETENTION_UNSUPPORTED
            return lp_pb.CheckTenantKBDispositionResponse(
                supported=supported,
                reason_code=reason,
                asset_count=asset_count,
                unknown=False,
                checked_at=_ts(checked_at),
            )

        # PURGE: both object and vector sides must be available, and every
        # old signed-upload window must have a verified bound. A KB identity
        # (row/issue/item, or an original create that could have produced a
        # collection) means a signed URL may exist.
        supported = True
        reason = ""
        if has_upload_capable_asset:
            ok, _ttl, _duration = self._upload_close_config()
            if not ok:
                supported = False
                reason = repo.UPLOADS_NOT_QUIESCED
        return lp_pb.CheckTenantKBDispositionResponse(
            supported=supported,
            reason_code=reason,
            asset_count=asset_count,
            unknown=False,
            checked_at=_ts(checked_at),
        )

    # ── Fence / Drain / Dispose / Get ───────────────────────────────────────

    async def fence_command(self, command: Any) -> lp_pb.TenantComponentResult:
        normalized = _command_snapshot(command, "FENCE")
        if self._pool is None:
            raise RuntimeError("DB pool not configured")
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                accepted = await repo.accept_command_in_tx(
                    conn, command=normalized, action="FENCE"
                )
                if accepted.get("phase") == "ACCEPTED":
                    await repo.request_tenant_work_close_in_tx(
                        conn, command_id=str(accepted["command_id"])
                    )
                    await repo.cancel_unstarted_kb_creates_in_tx(
                        conn, command_id=str(accepted["command_id"])
                    )
                    await repo.cancel_undispatched_outbox_in_tx(
                        conn, command_id=str(accepted["command_id"])
                    )
                    accepted = await repo.update_command_result_in_tx(
                        conn,
                        command_id=str(accepted["command_id"]),
                        phase="SUCCEEDED",
                        effect="FENCED",
                        owner_phase="FENCED",
                        result_ref=(
                            f"kb-fence:{normalized['tenant_id']}:"
                            f"{normalized['command_id']}"
                        ),
                    ) or accepted
        return _result_pb(accepted)

    async def drain_command(self, command: Any) -> lp_pb.TenantComponentResult:
        normalized = _command_snapshot(command, "DRAIN")
        if self._pool is None:
            raise RuntimeError("DB pool not configured")
        await self._recover_open_kb_creates(tenant_id=normalized["tenant_id"])
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                accepted = await repo.accept_command_in_tx(
                    conn, command=normalized, action="DRAIN"
                )
                if accepted.get("phase") == "SUCCEEDED":
                    return _result_pb(accepted)
                result = await self._evaluate_drain_in_tx(
                    conn,
                    tenant_id=normalized["tenant_id"],
                    command_id=str(accepted["command_id"]),
                )
        return _result_pb(result)

    async def dispose_command(self, command: Any) -> lp_pb.TenantComponentResult:
        normalized = _command_snapshot(command, "DISPOSE")
        if self._pool is None:
            raise RuntimeError("DB pool not configured")
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                accepted = await repo.accept_command_in_tx(
                    conn, command=normalized, action="DISPOSE"
                )
                if repo.command_is_terminal(accepted):
                    return _result_pb(accepted)
                # An explicit DisposeTenantKB retry is the only path allowed to
                # return BLOCKED object-version rows to PENDING. The periodic
                # reconciler must not reset them on every pass.
                await disposal_repo.reset_blocked_object_versions_for_command_in_tx(
                    conn,
                    tenant_id=str(normalized["tenant_id"]),
                    command_id=str(accepted["command_id"]),
                )
        # The RPC only accepts/reads the frozen command. The periodic
        # reconciler continues the catalog/vector/object disposal after the
        # Governance budget and across process restarts.
        return _result_pb(accepted)

    async def reconcile_disposals(self) -> int:
        """Advance accepted DisposeTenantKB commands on the periodic worker."""
        return await self._disposal.reconcile_disposals()

    async def get_command(
        self, *, resource_tenant_id: str, command_id: str
    ) -> lp_pb.TenantComponentResult:
        if not resource_tenant_id:
            raise ValueError("resource_tenant_id is required")
        if not command_id:
            raise ValueError("command_id is required")
        try:
            uuid.UUID(resource_tenant_id)
            uuid.UUID(command_id)
        except ValueError as exc:
            raise ValueError("resource_tenant_id and command_id must be UUIDs") from exc
        if self._pool is None:
            raise RuntimeError("DB pool not configured")
        async with self._pool.acquire() as conn:
            row = await repo.get_command(
                conn, tenant_id=resource_tenant_id, command_id=command_id
            )
        if row is None:
            raise LookupError("tenant lifecycle command not found")
        return _result_pb(row)

    # ── drain evaluation ────────────────────────────────────────────────────

    async def _evaluate_drain_in_tx(
        self,
        conn: Any,
        *,
        tenant_id: str,
        command_id: str,
    ) -> dict[str, Any]:
        command = await repo.get_command(
            conn, tenant_id=tenant_id, command_id=command_id
        )
        if command is None:
            raise LookupError("drain command not found")
        fence = await repo.get_tenant_fence(
            conn, tenant_id=tenant_id, scope_key=str(command["scope"])
        )
        if fence is None:
            row = await repo.update_command_result_in_tx(
                conn,
                command_id=command_id,
                phase="BLOCKED",
                reason_code=repo.TENANT_NOT_FENCED,
                retryable=False,
            )
            return row or command

        status = await repo.get_drain_status(
            conn, tenant_id=tenant_id, command_id=command_id
        )

        ok, ttl, duration = self._upload_close_config()
        uploads = status["uploads"]
        if uploads:
            if not ok:
                row = await repo.update_command_result_in_tx(
                    conn,
                    command_id=command_id,
                    phase="BLOCKED",
                    owner_phase="WAIT_UPLOAD_QUIET",
                    reason_code=repo.UPLOADS_NOT_QUIESCED,
                    reason_message=(
                        "no verified legacy presign TTL / request-duration "
                        "bound is configured"
                    ),
                    retryable=True,
                )
                return row or command
            deadline = self._upload_deadline(
                fence=fence, uploads=uploads, ttl=ttl, duration=duration
            )
            if _utcnow() < deadline:
                row = await repo.update_command_result_in_tx(
                    conn,
                    command_id=command_id,
                    phase="RUNNING",
                    owner_phase="WAIT_UPLOAD_QUIET",
                    reason_message=(
                        f"waiting for signed upload window until "
                        f"{deadline.isoformat()}"
                    ),
                    retryable=True,
                )
                return row or command
            # Only quiesce issues whose expires_at + verified request duration
            # is already behind us; never shorten the signed window.
            await repo.quiesce_expired_upload_issues_in_tx(
                conn,
                tenant_id=tenant_id,
                now=_utcnow() - timedelta(seconds=duration),
            )
            status = await repo.get_drain_status(
                conn, tenant_id=tenant_id, command_id=command_id
            )
            if status["uploads"]:
                row = await repo.update_command_result_in_tx(
                    conn,
                    command_id=command_id,
                    phase="RUNNING",
                    owner_phase="WAIT_UPLOAD_QUIET",
                    retryable=True,
                )
                return row or command

        if status["unsent_outbox_count"] > 0:
            # Normally Fence already cancelled these; cancel any race loser
            # here so Drain does not depend on the dispatcher's next poll.
            await repo.cancel_undispatched_outbox_in_tx(
                conn, command_id=command_id
            )
            status = await repo.get_drain_status(
                conn, tenant_id=tenant_id, command_id=command_id
            )
            if status["unsent_outbox_count"] > 0:
                row = await repo.update_command_result_in_tx(
                    conn,
                    command_id=command_id,
                    phase="RUNNING",
                    owner_phase="WAIT_OUTBOX",
                    retryable=True,
                )
                return row or command

        works = status["works"]
        unknown = [
            w
            for w in works
            if str(w.get("state") or "") == "UNKNOWN"
            or (
                str(w.get("kind") or "") == "KB_CREATE"
                and str(w.get("create_outcome") or "") == "UNKNOWN"
            )
        ]
        if unknown:
            row = await repo.update_command_result_in_tx(
                conn,
                command_id=command_id,
                phase="BLOCKED",
                owner_phase="WAIT_KB_CREATE",
                reason_code=repo.KB_CREATE_RESULT_UNKNOWN,
                reason_message=(
                    "an original external collection create/knowledge-base "
                    "target is still unknown; source data is kept"
                ),
                retryable=True,
            )
            return row or command
        if works:
            row = await repo.update_command_result_in_tx(
                conn,
                command_id=command_id,
                phase="RUNNING",
                owner_phase="WAIT_WORK",
                reason_code="DEPENDENCIES_NOT_DRAINED",
                reason_message=(
                    "waiting for original parse/rebuild/query/KB_CREATE work"
                ),
                retryable=True,
            )
            return row or command

        row = await repo.update_command_result_in_tx(
            conn,
            command_id=command_id,
            phase="SUCCEEDED",
            effect="DRAINED",
            owner_phase="DRAINED",
            result_ref=f"kb-drain:{tenant_id}:{command_id}",
        )
        return row or command

    async def reconcile_drains(self) -> int:
        """Advance accepted Drain commands (called by the main-loop worker)."""
        if self._pool is None:
            return 0
        async with self._pool.acquire() as conn:
            commands = await repo.list_active_drain_commands(conn)
        advanced = 0
        for command in commands:
            try:
                await self._recover_open_kb_creates(
                    tenant_id=str(command["tenant_id"])
                )
                async with self._pool.acquire() as conn:
                    async with conn.transaction():
                        await self._evaluate_drain_in_tx(
                            conn,
                            tenant_id=str(command["tenant_id"]),
                            command_id=str(command["command_id"]),
                        )
                advanced += 1
            except Exception:  # noqa: BLE001 — reconciler must survive one row
                logger.exception(
                    "tenant lifecycle: failed to reconcile drain command %s",
                    command.get("command_id"),
                )
        return advanced

    # ── KB_CREATE recovery ──────────────────────────────────────────────────

    async def _recover_open_kb_creates(self, *, tenant_id: str) -> None:
        if self._pool is None:
            return
        try:
            async with self._pool.acquire() as conn:
                works = await repo.list_tenant_work(conn, tenant_id=tenant_id)
        except Exception:  # noqa: BLE001 — Drain reports unknown/blocked
            logger.exception(
                "tenant lifecycle: failed to list work for tenant %s", tenant_id
            )
            return
        for work in works:
            if str(work.get("kind") or "") != "KB_CREATE":
                continue
            if str(work.get("state") or "") not in (
                "RUNNING",
                "CLOSING",
                "UNKNOWN",
            ):
                continue
            if str(work.get("create_stage") or "") not in _KB_CREATE_OPEN_STAGES:
                continue
            try:
                await self.recover_kb_create(work)
            except Exception:  # noqa: BLE001 — one target must not stop others
                logger.exception(
                    "tenant lifecycle: KB_CREATE recovery failed for work %s",
                    work.get("work_id"),
                )

    async def recover_kb_create(self, work: dict[str, Any]) -> dict[str, Any] | None:
        """Converge an original KB_CREATE by its persisted target identity.

        Only a positive collection probe resolves PRESENT. A single absent
        probe never writes ABSENT/DONE: the old _create_kb process may still be
        in flight, and an absent result cannot prove a late create will not
        land. That keeps Drain blocked (honest) until the original call is
        otherwise confirmed.
        """
        work_id = str(work.get("work_id") or "")
        owner_id = str(work.get("owner_id") or "")
        epoch = int(work.get("epoch") or 0)
        stage = str(work.get("create_stage") or "")
        collection = str(work.get("collection_name") or "")
        if not work_id or not owner_id or not collection:
            return None
        if self._vector_store is None:
            return None

        if stage == "METADATA_RECORDED":
            if self._pool is None:
                return None
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    return await repo.mark_kb_create_metadata_recorded_in_tx(
                        conn, work_id=work_id, owner_id=owner_id, epoch=epoch
                    )

        try:
            present = await self._vector_store.has_collection(name=collection)
        except VectorStoreError:
            present = False

        if not present:
            # A single absent (or failed) probe is NOT an ABSENT result. The
            # original _create_kb call may still be in flight (or an old API
            # process may still be rolling); record CREATE_UNKNOWN/UNKNOWN so
            # Drain stays blocked instead of deleting the catalog early.
            if stage != "CREATE_UNKNOWN":
                if self._pool is None:
                    return None
                async with self._pool.acquire() as conn:
                    async with conn.transaction():
                        return await repo.record_kb_collection_result_in_tx(
                            conn,
                            work_id=work_id,
                            owner_id=owner_id,
                            epoch=epoch,
                            result={"outcome": "UNKNOWN"},
                        )
            return None

        if self._pool is None:
            return None
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                recorded = await repo.record_kb_collection_result_in_tx(
                    conn,
                    work_id=work_id,
                    owner_id=owner_id,
                    epoch=epoch,
                    result={
                        "outcome": "PRESENT",
                        "vector_store_id": collection,
                    },
                )
                if recorded is None:
                    return None
                return await repo.mark_kb_create_metadata_recorded_in_tx(
                    conn, work_id=work_id, owner_id=owner_id, epoch=epoch
                )


class TenantKBLifecycleServicer(lp_grpc.TenantKBLifecycleServiceServicer):
    """gRPC servicer: trusted identity check + async bridge."""

    def __init__(self, service: TenantLifecycleService) -> None:
        self._service = service

    @staticmethod
    def _run(coro: Any) -> Any:
        # Lazy import avoids a cycle: grpc_server imports the lifecycle
        # repository (not this service), and both must share the gRPC loop the
        # asyncpg pool was created on.
        from app.api.grpc_server import _run_async

        return _run_async(coro)

    def CheckTenantKBDisposition(self, request, context):
        try:
            return self._run(
                self._service.check_disposition(
                    resource_tenant_id=str(request.resource_tenant_id or ""),
                    scope_key=str(request.scope_key or ""),
                    disposition=request.disposition,
                    retention_ref=(
                        request.retention_ref
                        if request.HasField("retention_ref")
                        else None
                    ),
                )
            )
        except Exception as exc:  # noqa: BLE001 — map to gRPC status
            _abort_for_error(context, exc)
            raise  # unreachable after abort

    def FenceTenantKB(self, request, context):
        command = request.command
        try:
            return self._run(self._service.fence_command(command))
        except Exception as exc:  # noqa: BLE001
            _abort_for_error(context, exc)
            raise

    def DrainTenantKB(self, request, context):
        command = request.command
        try:
            return self._run(self._service.drain_command(command))
        except Exception as exc:  # noqa: BLE001
            _abort_for_error(context, exc)
            raise

    def DisposeTenantKB(self, request, context):
        command = request.command
        try:
            return self._run(self._service.dispose_command(command))
        except Exception as exc:  # noqa: BLE001
            _abort_for_error(context, exc)
            raise

    def GetComponentCommand(self, request, context):
        try:
            return self._run(
                self._service.get_command(
                    resource_tenant_id=str(request.resource_tenant_id or ""),
                    command_id=str(request.command_id or ""),
                )
            )
        except LookupError:
            context.abort(grpc.StatusCode.NOT_FOUND, "COMMAND_NOT_FOUND")
            raise
        except Exception as exc:  # noqa: BLE001
            _abort_for_error(context, exc)
            raise
