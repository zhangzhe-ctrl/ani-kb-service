"""kb-service NATS parse consumer (Plan step 6, issue-033; sole path
since KB-SPLIT-P4A / ADR 0001 §一-1.3).

Owns the parse pipeline. Consumes messages from
``ani.tasks.kb.parse.v2`` (the sole parse subject after KB-SPLIT-P4A; the
legacy ``ani.tasks.kb.parse`` and the rag-engine ``parse_worker`` were
removed) and dispatches each to ``ParseOrchestrator.process_document``.

Transport is a JetStream durable push consumer (ManualAck) on the
ANI_TASKS WorkQueue stream — at-least-once delivery, per the deploy
contract (component-contracts/nats.yaml) and the Go message_bus
Subscribe path. Ack semantics (see app/consumers/jetstream.py):
success → Ack, invalid JSON → Ack (poison pill swallowed; the durable
outbox row keeps the audit trail), unhandled crash → neither Ack nor
Nak (silent for ack_wait redelivery — a redelivery simply re-runs the
pipeline from the top, which self-heals: the orchestrator's re-entrant
chunk cleanup and the ready-skip make the second pass idempotent).
While a parse runs, an InProgress heartbeat (ack_wait/3) renews the
delivery lease so a long parse is never redelivered mid-run.

Always on — started unconditionally by main.py. The Outbox Dispatcher
publishes to the v2 subject, so the consumer and the dispatcher stay in
sync.

Idempotency (SPEC §5.4 at-least-once):
  - Duplicate messages do not cause duplicate parses. ``ParseOrchestrator``
    checks ``parse_status == 'ready'`` before doing any work (see
    parse_orchestrator.py ``process_document`` idempotency guard), so a
    redelivered message for an already-ingested document is a no-op.
  - The ``pending → parsing`` UPDATE also doubles as a row-existence check;
    a document that was deleted between publish and consume is skipped
    (the orchestrator returns early when the UPDATE matches 0 rows).

Payload shape (from kb-service outbox_events, SPEC §6.1)::

    {"doc_id", "kb_id", "storage_path", "tenant_id",
     "file_name", "chunk_size", "task_id",
     "embedding_service_id"?, "chat_service_id"?}

``embedding_service_id`` / ``chat_service_id`` are inference service version
UUIDs (payload v3). Messages without them (v2, published before this change)
fall back to the KB columns, then to the legacy model name via
``kb_inference_service_mapping``; an unmappable model fails the run with an
explicit reason (never a silent model switch).

``task_id`` (optional) references the kb_operations row created by
CompleteDocumentUpload / ReparseDocument; when present the consumer
closes it (completed/failed) once the document reaches a terminal
parse_status. Messages without it (pre-change) keep the old behavior.

The consumer additionally resolves ``file_type`` and ``vector_store_id``
from the database (they are not carried in the outbox payload) before
calling the orchestrator:
  - ``file_type``: read from ``kb_documents`` (written by
    GetDocumentUploadURL / CompleteDocumentUpload).
  - ``vector_store_id``: read from ``knowledge_bases`` (set by CreateKB).
"""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from typing import Any, Protocol, runtime_checkable

import asyncpg

from app.consumers import jetstream
from app.core.config import settings
from app.consumers.runtime_endpoint import (
    RuntimeEndpointResolutionError,
    resolve_inference_service_id,
    resolve_runtime_endpoint,
)
from app.observability import metrics
from app.observability.correlation import corr
from app.repositories import operation as operation_repo
from app.repositories import audit as audit_repo
from app.repositories import document as doc_repo
from app.repositories import knowledge_base as kb_repo
from app.repositories import tenant_lifecycle as tenant_lifecycle_repo

logger = logging.getLogger(__name__)

# Concurrency bound: parse is CPU/IO heavy; cap in-flight tasks to protect
# the process under burst load (mirrors rag-engine parse_worker
# DEFAULT_MAX_CONCURRENCY).
DEFAULT_MAX_CONCURRENCY = 4

# JetStream durable identity (Go model-import-worker style constants:
# AckWait 30m — a single document parse can take that long for large
# files, and it matches the rebuild consumer / Go worker precedent so
# the fleet has one convention; MaxDeliver 3 — enough redeliveries for
# one crash-restart cycle, without an endless retry loop; MaxAckPending
# == DEFAULT_MAX_CONCURRENCY — the durable's delivery backpressure
# matches the handler semaphore).
PARSE_DURABLE = "kb-parse-consumer"
PARSE_ACK_WAIT = 30 * 60          # seconds
PARSE_MAX_DELIVER = 3

# Cap for the error message copied into the result audit row's error_msg
# (the orchestrator's sanitized message is already length-bounded; this is
# a defensive trim so the audit row stays small).
_RESULT_AUDIT_MSG_MAX = 512


def _truncate_audit_text(text: str) -> str:
    return text if len(text) <= _RESULT_AUDIT_MSG_MAX else text[:_RESULT_AUDIT_MSG_MAX]


@runtime_checkable
class _ParseOrchestrator(Protocol):
    """Subset of ParseOrchestrator used by the consumer."""

    async def process_document(
        self,
        *,
        tenant_id: str,
        kb_id: str,
        doc_id: str,
        storage_path: str,
        file_name: str,
        file_type: str,
        chunk_size: int,
        vector_store_id: str,
        embedding_model: str = "",
        generate_model: str = "",
        embed_runtime_endpoint: str = "",
        generate_runtime_endpoint: str = "",
        run_id: str = "",
    ) -> None: ...


class ParseConsumer:
    """NATS consumer that dispatches parse messages to ParseOrchestrator.

    Lifecycle::

        consumer = ParseConsumer(
            nats_client=nc,
            db_pool=pool,
            orchestrator=parse_orchestrator,
            subject="ani.tasks.kb.parse.v2",
        )
        await consumer.start()    # subscribe
        ...
        await consumer.stop()     # unsubscribe + drain in-flight

    The consumer uses a push subscription with a callback (``cb=_on_msg``)
    that spawns a bounded ``asyncio.Task`` per message, decoupling NATS
    callback latency from the heavy parse work (same pattern as rag-engine
    parse_worker).
    """

    def __init__(
        self,
        *,
        nats_client: Any,
        db_pool: asyncpg.Pool,
        orchestrator: _ParseOrchestrator,
        subject: str,
        max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
        inference_service_client: Any | None = None,
        durable: str = PARSE_DURABLE,
    ) -> None:
        self._nats = nats_client
        self._pool = db_pool
        self._orchestrator = orchestrator
        self._subject = subject
        # Durable name must be per-deployment when several kb-service
        # instances share one NATS cluster: a shared durable makes them a
        # single consume group, so an instance can win a message whose
        # document lives in another instance's database and ack it away
        # (see config.nats_parse_durable).
        self._durable = durable
        self._max_concurrency = max_concurrency
        # Resolves (tenant_id, served_model_name) → runtime_endpoint so the
        # parse pipeline can direct-connect to the tenant's inference service.
        # Optional: when None (local/unit setups) endpoints stay empty, which
        # keeps the pre-resolver behavior. When configured, a resolution
        # failure fails the parse run instead of calling rag-engine with an
        # empty endpoint (issue-004 rejects that with INVALID_ARGUMENT).
        self._inference_service_client = inference_service_client
        self._subscription = None
        self._semaphore: asyncio.Semaphore | None = None
        self._pending: set[asyncio.Task] = set()
        self._stopped = True
        # S3-KB-CONTROL: stable owner identity for claimed PARSE work. Each
        # delivery claims or takes over its work row with this owner; the
        # finish SQL pins (owner_id, epoch) so a stale worker cannot close the
        # task after a newer delivery took over.
        self._work_owner = f"kb-parse:{uuid.uuid4()}"

    async def _resolve_runtime_endpoint(
        self, *, tenant_id: str, inference_service_id: str
    ) -> Any | None:
        """Resolve the runtime snapshot for one inference service version UUID.

        Returns ``None`` when no client is configured or the id is empty.
        Raises ``RuntimeEndpointResolutionError`` when the client is
        configured but cannot resolve the id — callers must fail the run
        rather than pass an empty endpoint to rag-engine (ADR §二-R4-b).
        """
        return await resolve_runtime_endpoint(
            self._inference_service_client,
            tenant_id=tenant_id,
            inference_service_id=inference_service_id,
            component="parse_consumer",
        )

    async def start(self) -> None:
        """Subscribe to the v2 subject and begin consuming."""
        self._stopped = False
        self._semaphore = asyncio.Semaphore(self._max_concurrency)
        js = self._nats.jetstream()
        await jetstream.ensure_ani_tasks_stream(js)
        self._subscription = await jetstream.subscribe_durable(
            js,
            subject=self._subject,
            durable=self._durable,
            cb=self._on_msg,
            ack_wait=PARSE_ACK_WAIT,
            max_deliver=PARSE_MAX_DELIVER,
            max_ack_pending=self._max_concurrency,
        )
        logger.info(
            "parse_consumer: subscribed to %s (durable=%s)",
            self._subject, self._durable,
        )

    async def stop(self, timeout: float = 5.0) -> None:
        """Unsubscribe and drain in-flight tasks.

        Sets ``_stopped`` first so the NATS callback rejects new messages
        during the drain (mirrors rag-engine parse_worker stop/start race
        guard). Unlike the rag-engine version, this implementation catches
        ``asyncio.TimeoutError`` so a slow drain doesn't propagate the
        exception or skip ``_pending.clear()``; lingering tasks are cancelled.
        """
        self._stopped = True
        if self._subscription is not None:
            try:
                await self._subscription.unsubscribe()
            except Exception:  # noqa: BLE001 — best-effort
                pass
            self._subscription = None
        # Drain in-flight tasks; cancel lingering tasks on timeout
        if self._pending:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*self._pending, return_exceptions=True),
                    timeout=timeout,
                )
            except asyncio.TimeoutError:
                logger.warning(
                    "parse_consumer: drain timed out, cancelling %d "
                    "lingering tasks", len(self._pending),
                )
                # cancel-then-await: cancelling only requests interruption;
                # each task is awaited so cleanup (ack/nak) actually runs
                # before stop() returns. A bare cancel without await
                # leaves the tasks orphaned on a closing event loop.
                for task in self._pending:
                    task.cancel()
                await asyncio.gather(*self._pending, return_exceptions=True)
            self._pending.clear()

    async def _on_msg(self, msg: Any) -> None:
        """NATS callback: spawn a bounded task per message.

        Does NOT process inline — parse work is heavy and would block the
        NATS client dispatch loop. The task is tracked in ``_pending`` and
        removed via a ``done_callback`` (so the set doesn't grow unbounded).
        """
        if self._stopped:
            # Reject messages during shutdown (stop/start race guard).
            return
        if self._semaphore is None:
            self._semaphore = asyncio.Semaphore(self._max_concurrency)
        task = asyncio.create_task(self._handle(msg))
        self._pending.add(task)
        task.add_done_callback(self._on_task_done)
        # KB-SPLIT-P3C (issue-063): in-flight gauge for the durable consumer.
        metrics.set_consumer_inflight("parse", len(self._pending))

    def _on_task_done(self, task: asyncio.Task) -> None:
        """Drop a finished task from ``_pending`` and refresh the gauge."""
        self._pending.discard(task)
        metrics.set_consumer_inflight("parse", len(self._pending))

    async def _handle(self, msg: Any) -> None:
        """Process one NATS message with bounded concurrency.

        JetStream ack policy (ManualAck; see jetstream.py):
          - invalid payload → Ack: it can never succeed on redelivery
            (poison pill); the durable outbox row keeps the audit trail;
          - any normal return of ``process_message`` (including the
            orchestrator's own swallowed failures — it writes
            parse_status='failed' and the consumer closes the task row
            accordingly) → Ack: the doc/task rows are the source of
            truth and a redelivery would just re-check and skip;
          - unhandled crash → neither Ack nor Nak. The message goes
            silent and JetStream redelivers after ack_wait (30 min); the
            redelivery re-runs the pipeline from the top, which
            self-heals: the orchestrator's pending→parsing UPDATE matches
            the row (no status gate), its re-entrant chunk cleanup
            removes the old chunks, and the ready-skip covers any doc
            the first pass had already finished. A Nak instead would
            hammer the backend with immediate retries of a parse that
            may be failing for a load-related reason.
        """
        async with self._semaphore:  # type: ignore[union-attr]
            # KB-SPLIT-P3C (issue-063): count JetStream redeliveries. A
            # num_delivered > 1 means a prior delivery's lease was not renewed
            # (crash / lease expiry) and JetStream re-sent it — the "retry"
            # event. Metadata is best-effort; a missing metadata must not break
            # handling.
            try:
                meta = msg.metadata
                if meta is not None and getattr(meta, "num_delivered", 1) > 1:
                    metrics.inc_consumer_retry("parse")
            except Exception:  # noqa: BLE001 — metadata is best-effort
                pass
            try:
                payload = json.loads(msg.data.decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError(
                        f"payload is {type(payload).__name__}, expected object"
                    )
            except Exception as exc:  # noqa: BLE001
                logger.error("parse_consumer: invalid message payload: %s", exc)
                await jetstream.ack(msg)
                return
            # Renew the JetStream delivery lease while the handler runs
            # (in_progress every ack_wait/3, mirroring the Go heartbeat
            # goroutine) so a long parse is never redelivered mid-run.
            heartbeat = asyncio.create_task(
                jetstream.heartbeat_loop(msg, PARSE_ACK_WAIT / 3)
            )
            try:
                await self.process_message(payload)
                await jetstream.ack(msg)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                logger.exception(
                    "parse_consumer: unhandled crash; leaving message "
                    "unacked for ack_wait redelivery (pipeline re-runs "
                    "from the top and self-heals)"
                )
            finally:
                # Stop renewing the delivery lease before the outcome is
                # final; on crash paths this is what lets JetStream
                # schedule the redelivery at all.
                heartbeat.cancel()
                try:
                    await heartbeat
                except asyncio.CancelledError:
                    pass

    async def _claim_parse_work(
        self, *, tenant_id: str, original_id: str
    ) -> dict[str, Any] | None:
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                return await tenant_lifecycle_repo.claim_tenant_work_in_tx(
                    conn,
                    tenant_id=tenant_id,
                    work_kind="PARSE",
                    original_id=original_id,
                    owner_id=self._work_owner,
                    epoch=1,
                    # A redelivery may finish work accepted before a Fence;
                    # it must never start a new parse under a closed tenant.
                    allow_closing_takeover=True,
                )

    async def _finish_work(
        self,
        work: dict[str, Any] | None,
        *,
        result: dict[str, Any],
    ) -> None:
        if work is None or not work.get("work_id"):
            return
        try:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    await tenant_lifecycle_repo.finish_tenant_work_in_tx(
                        conn,
                        work_id=str(work["work_id"]),
                        owner_id=str(work.get("owner_id") or ""),
                        epoch=int(work.get("epoch") or 0),
                        result=result,
                    )
        except Exception as exc:  # noqa: BLE001 — work close is best-effort
            logger.warning(
                "parse_consumer: failed to finish work %s: %s",
                work.get("work_id"), exc,
            )

    async def _fail_task_for_closing(
        self, *, tenant_id: str, task_id: str
    ) -> None:
        if not task_id:
            return
        try:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    await tenant_lifecycle_repo.close_operation_for_tenant_closing_in_tx(
                        conn, tenant_id=tenant_id, operation_id=task_id
                    )
        except Exception as exc:  # noqa: BLE001 — task close is best-effort
            logger.warning(
                "parse_consumer: failed to close task %s for TENANT_CLOSING: %s",
                task_id, exc,
            )

    async def _close_taken_over_work_for_closing(
        self, *, tenant_id: str, task_id: str, work: dict[str, Any]
    ) -> None:
        """Close the original task and the work taken over after a Fence.

        The work was accepted before the tenant closed and its first
        delivery is gone; this redelivery owns the close-out. Both records
        commit in one transaction and only then does _handle ACK the
        message. Failures propagate so the message stays unacked for a
        redelivery (which then sees DONE or takes over again).
        """
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                if task_id:
                    await tenant_lifecycle_repo.close_operation_for_tenant_closing_in_tx(
                        conn, tenant_id=tenant_id, operation_id=task_id
                    )
                finished = await tenant_lifecycle_repo.finish_tenant_work_in_tx(
                    conn,
                    work_id=str(work["work_id"]),
                    owner_id=str(work.get("owner_id") or ""),
                    epoch=int(work.get("epoch") or 0),
                    result={"status": "failed", "reason_code": "TENANT_CLOSING"},
                )
                if finished is None:
                    raise RuntimeError(
                        "closing takeover lost ownership of tenant work"
                    )

    async def process_message(self, payload: dict[str, Any]) -> None:
        """Run the parse pipeline for one task payload.

        Payload shape (from kb-service outbox, SPEC §6.1)::

            {"doc_id", "kb_id", "storage_path", "tenant_id",
             "file_name", "chunk_size", "task_id"}

        Resolves ``file_type`` (from kb_documents) and ``vector_store_id``
        (from knowledge_bases) before calling the orchestrator.
        """
        doc_id = payload.get("doc_id", "")
        kb_id = payload.get("kb_id", "")
        storage_path = payload.get("storage_path", "")
        tenant_id = payload.get("tenant_id", "")
        file_name = payload.get("file_name", "")
        chunk_size = payload.get("chunk_size") or 1024
        # KB-SPLIT-P3C (issue-063): run_id (= kb_operations task_id) is the
        # fourth correlation element; read it up front so every log line
        # below can carry it (empty for pre-task_id messages).
        task_id = payload.get("task_id") or ""
        corr_ctx = corr(kb_id=kb_id, doc_id=doc_id, run_id=task_id)

        if not doc_id or not kb_id or not tenant_id:
            logger.error(
                "parse_consumer: missing required fields "
                "(doc_id=%s kb_id=%s tenant_id=%s) %s",
                doc_id, kb_id, tenant_id, corr_ctx,
            )
            return

        # S3-KB-CONTROL: register the real activity before any work starts.
        # The claim locks the tenant fence: a CLOSING tenant rejects new parse
        # execution; a redelivery takes over only after the prior delivery's
        # lease is gone, and the epoch bump fences the old worker's finish.
        try:
            work = await self._claim_parse_work(
                tenant_id=tenant_id, original_id=task_id or doc_id
            )
        except Exception:
            logger.exception(
                "parse_consumer: failed to claim work for doc %s %s",
                doc_id, corr_ctx,
            )
            raise  # leave unacked for ack_wait redelivery
        work_outcome = str((work or {}).get("_outcome") or "")
        if work_outcome == "closing":
            logger.info(
                "parse_consumer: tenant %s is closing; refusing new parse for "
                "doc %s and closing the original task %s",
                tenant_id, doc_id, task_id,
            )
            await self._fail_task_for_closing(
                tenant_id=tenant_id, task_id=task_id
            )
            return
        if work_outcome == "closing_takeover":
            logger.info(
                "parse_consumer: tenant %s is closing; taking over the "
                "redelivered parse work to close doc %s and task %s",
                tenant_id, doc_id, task_id,
            )
            await self._close_taken_over_work_for_closing(
                tenant_id=tenant_id, task_id=task_id, work=work
            )
            return
        if work_outcome == "already_done":
            logger.info(
                "parse_consumer: work for doc %s is already done; duplicate "
                "delivery skipped %s", doc_id, corr_ctx,
            )
            await self._close_existing_parse_task(
                tenant_id=tenant_id, kb_id=kb_id, doc_id=doc_id,
                task_id=task_id, work=work,
            )
            return
        if work_outcome in ("in_flight", "unknown"):
            logger.warning(
                "parse_consumer: work for doc %s is %s; not starting another "
                "parse %s", doc_id, work_outcome, corr_ctx,
            )
            return

        # Resolve file_type and vector_store_id from the database.
        # These are not carried in the outbox payload.
        try:
            async with self._pool.acquire() as conn:
                doc_row = await doc_repo.get_document(
                    conn, tenant_id=tenant_id, kb_id=kb_id, doc_id=doc_id,
                )
                kb_row = await kb_repo.get_kb(
                    conn, tenant_id=tenant_id, kb_id=kb_id,
                )
        except Exception as exc:  # noqa: BLE001
            logger.exception(
                "parse_consumer: failed to resolve doc/kb metadata for "
                "doc %s: %s %s", doc_id, exc, corr_ctx,
            )
            return

        if not doc_row:
            logger.warning(
                "parse_consumer: doc %s not found in kb_documents, skipping %s",
                doc_id, corr_ctx,
            )
            await self._finish_work(
                work, result={"status": "skipped", "reason": "DOC_NOT_FOUND"}
            )
            return

        # Resolve the kb-owned object key for the original document. The
        # outbox payload carries ``storage_path`` (written at complete time,
        # #058 D1 对象自管); fall back to kb_documents.storage_path when the
        # payload omits it (older messages / rebuild path). The key is used to
        # sign the internal-view presigned GET URL for rag-engine.Parse.
        if not storage_path:
            storage_path = str(doc_row.get("storage_path") or "")
        if not storage_path:
            logger.error(
                "parse_consumer: cannot resolve storage_path for doc %s "
                "(not in payload, not in kb_documents); skipping %s",
                doc_id, corr_ctx,
            )
            await self._finish_work(
                work,
                result={"status": "error", "reason": "STORAGE_PATH_MISSING"},
            )
            return

        file_type = doc_row.get("file_type", "") or ""
        if not file_type:
            logger.error(
                "parse_consumer: doc %s has no file_type, skipping %s",
                doc_id, corr_ctx,
            )
            await self._finish_work(
                work, result={"status": "error", "reason": "FILE_TYPE_MISSING"}
            )
            return

        if not file_name:
            file_name = doc_row.get("file_name", "") or ""

        vector_store_id = ""
        embedding_model = ""
        generate_model = ""
        if kb_row:
            vector_store_id = str(kb_row.get("vector_store_id") or "")
            # Legacy config names, only used when no resolver client is
            # configured (local/unit setups keep the pre-existing behavior).
            embedding_model = str(kb_row.get("embedding_model") or "")
            generate_model = str(kb_row.get("default_inference_service") or "")
        if not vector_store_id:
            logger.error(
                "parse_consumer: kb %s has no vector_store_id, skipping "
                "doc %s %s", kb_id, doc_id, corr_ctx,
            )
            await self._finish_work(
                work,
                result={"status": "error", "reason": "VECTOR_STORE_ID_MISSING"},
            )
            return

        # Resolve the inference service version UUIDs for the embedding (write
        # path) and chat (document summary) legs. Priority: payload v3 field →
        # KB column → legacy KB model name via kb_inference_service_mapping →
        # env fallback (single-tenant only) → explicit failure. A missing
        # mapping must fail the run, never silently switch models.
        try:
            async with self._pool.acquire() as conn:
                embedding_service_id = await resolve_inference_service_id(
                    conn,
                    tenant_id=tenant_id,
                    explicit_id=payload.get("embedding_service_id") or "",
                    kb_row=kb_row,
                    role="embedding",
                    env_fallback=settings.kb_embedding_service_id,
                )
                chat_service_id = await resolve_inference_service_id(
                    conn,
                    tenant_id=tenant_id,
                    explicit_id=payload.get("chat_service_id") or "",
                    kb_row=kb_row,
                    role="chat",
                    env_fallback=settings.kb_chat_service_id,
                )
        except RuntimeEndpointResolutionError as exc:
            logger.error(
                "parse_consumer: failing parse for doc %s: %s %s",
                doc_id, exc, corr_ctx,
            )
            await self._fail_document_and_task(
                tenant_id=tenant_id, kb_id=kb_id, doc_id=doc_id,
                task_id=task_id, error_message=str(exc),
            )
            return

        # Resolve the tenant's inference-service endpoints per version: the
        # embedding leg is on the required path (a resolver failure fails this
        # document/task instead of calling rag-engine with an empty endpoint —
        # ADR §二-R4-b). Chat is best-effort (summary only), so its failure
        # merely skips the summary by leaving the endpoint empty.
        try:
            resolved_embed = await self._resolve_runtime_endpoint(
                tenant_id=tenant_id,
                inference_service_id=embedding_service_id,
            )
        except RuntimeEndpointResolutionError as exc:
            logger.error(
                "parse_consumer: failing parse for doc %s: %s %s",
                doc_id, exc, corr_ctx,
            )
            await self._fail_document_and_task(
                tenant_id=tenant_id, kb_id=kb_id, doc_id=doc_id,
                task_id=task_id, error_message=str(exc), work=work,
            )
            return

        embed_runtime_endpoint = resolved_embed.base_url if resolved_embed else ""
        resolved_embed_model = (
            resolved_embed.served_model_name if resolved_embed else embedding_model
        )

        generate_runtime_endpoint = ""
        resolved_generate_model = ""
        try:
            resolved_generate = await self._resolve_runtime_endpoint(
                tenant_id=tenant_id,
                inference_service_id=chat_service_id,
            )
            if resolved_generate is not None:
                generate_runtime_endpoint = resolved_generate.base_url
                resolved_generate_model = resolved_generate.served_model_name
        except RuntimeEndpointResolutionError as exc:
            logger.warning(
                "parse_consumer: skipping document summary for doc %s: %s %s",
                doc_id, exc, corr_ctx,
            )
        if resolved_generate_model == "" and generate_runtime_endpoint == "":
            # No resolver configured (local/unit setup): keep the legacy KB
            # config name so the orchestrator behaves exactly as before.
            resolved_generate_model = generate_model

        # Idempotency: ParseOrchestrator.process_document checks
        # parse_status == 'ready' and skips already-ingested documents.
        # The pending → parsing UPDATE also serves as a row-existence
        # check (0 rows → skip). Both guards live in the orchestrator,
        # so the consumer simply dispatches.
        try:
            await self._orchestrator.process_document(
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_id=doc_id,
                storage_path=storage_path,
                file_name=file_name,
                file_type=file_type,
                chunk_size=int(chunk_size),
                vector_store_id=vector_store_id,
                embedding_model=resolved_embed_model,
                generate_model=resolved_generate_model,
                embed_runtime_endpoint=embed_runtime_endpoint,
                generate_runtime_endpoint=generate_runtime_endpoint,
                run_id=task_id,
            )
        except Exception as exc:  # noqa: BLE001 — orchestrator handles errors
            logger.exception(
                "parse_consumer: orchestrator failed for doc %s: %s %s",
                doc_id, exc, corr_ctx,
            )

        # Task lifecycle closure (issue-047 follow-up): the orchestrator
        # records terminal state on kb_documents but never touches
        # kb_operations — without this close-out the row stays pending
        # forever and replay callers see no terminal status. The doc's
        # terminal parse_status decides completed vs failed; the
        # orchestrator swallows its own exceptions (writes failed), so a
        # re-read here is the single source of truth. Messages without a
        # task_id (published before this change) keep the old behavior.
        #
        # Result audit (operation-history display fix): the doc.parse /
        # doc.reparse audit row written at task creation only records the
        # *intent*, so a parse that later failed still showed success in
        # the KB operation history. _close_task_and_audit flips THAT row
        # in place (success: error_code stays NULL; failure: PARSE_FAILED
        # + the doc's sanitized error message) in the same transaction as
        # the task close — one entry per operation, not two.
        if not task_id:
            await self._finish_work(work, result={"status": "done"})
            return
        try:
            async with self._pool.acquire() as conn:
                doc_row = await doc_repo.get_document(
                    conn, tenant_id=tenant_id, kb_id=kb_id, doc_id=doc_id,
                )
                if not doc_row:
                    # Doc deleted mid-parse; nothing meaningful to record.
                    await self._finish_work(
                        work, result={"status": "skipped", "reason": "DOC_GONE"}
                    )
                    return
                status = doc_row.get("parse_status")
                if status == "ready":
                    await self._close_task_and_audit(
                        conn, tenant_id=tenant_id, kb_id=kb_id,
                        task_id=task_id, doc_row=doc_row, failed=False,
                        work=work,
                    )
                elif status == "failed":
                    await self._close_task_and_audit(
                        conn, tenant_id=tenant_id, kb_id=kb_id,
                        task_id=task_id, doc_row=doc_row, failed=True,
                        work=work,
                    )
                else:
                    # Non-terminal (pending/parsing/indexing) — e.g. the
                    # orchestrator skipped because the doc was concurrently
                    # reset; leave the task row for the next delivery but the
                    # consumer's execution is over and must not pin Drain.
                    logger.warning(
                        "parse_consumer: doc %s parse_status=%s after "
                        "processing, leaving task %s open %s",
                        doc_id, status, task_id, corr_ctx,
                    )
                    await self._finish_work(
                        work,
                        result={
                            "status": "non_terminal",
                            "parse_status": status,
                        },
                    )
        except Exception as exc:  # noqa: BLE001
            logger.exception(
                "parse_consumer: failed to close task %s for doc %s: %s %s",
                task_id, doc_id, exc, corr_ctx,
            )
            await self._finish_work(
                work,
                result={"status": "error", "error": str(exc)},
            )

    async def _close_existing_parse_task(
        self,
        *,
        tenant_id: str,
        kb_id: str,
        doc_id: str,
        task_id: str,
        work: dict[str, Any],
    ) -> None:
        """Close a task whose work finished before the task row was closed.

        A crash between the work finish and kb_operations close leaves the
        task open; a redelivery sees work=DONE. Re-running the parse is
        unnecessary, but the original task must still reach its terminal
        status (the work row's finish and the task close are not the same
        record).
        """
        if not task_id:
            return
        try:
            async with self._pool.acquire() as conn:
                doc_row = await doc_repo.get_document(
                    conn, tenant_id=tenant_id, kb_id=kb_id, doc_id=doc_id,
                )
                if not doc_row:
                    await self._finish_work(
                        work, result={"status": "skipped", "reason": "DOC_GONE"}
                    )
                    return
                status = doc_row.get("parse_status")
                if status == "ready":
                    await self._close_task_and_audit(
                        conn, tenant_id=tenant_id, kb_id=kb_id,
                        task_id=task_id, doc_row=doc_row, failed=False,
                        work=work,
                    )
                elif status == "failed":
                    await self._close_task_and_audit(
                        conn, tenant_id=tenant_id, kb_id=kb_id,
                        task_id=task_id, doc_row=doc_row, failed=True,
                        work=work,
                    )
                else:
                    await self._finish_work(
                        work,
                        result={"status": "non_terminal", "parse_status": status},
                    )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "parse_consumer: failed to close already-done task %s: %s",
                task_id, exc,
            )

    async def _fail_document_and_task(
        self,
        *,
        tenant_id: str,
        kb_id: str,
        doc_id: str,
        task_id: str,
        error_message: str,
        work: dict[str, Any] | None = None,
    ) -> None:
        """Mark the document failed and close its task with that message.

        Used when the run cannot start at all (runtime endpoint resolution
        failed): the document gets a terminal ``failed`` state carrying a
        locatable error message, so the operation history explains why no
        rag-engine call happened.

        Never downgrades an already-``ready`` document: the ready-skip lives
        in the orchestrator, but resolution happens before that call, so a
        redelivered message for an ingested document hitting a transient
        resolver outage would otherwise overwrite its terminal state (and
        error_message) with ``failed``.
        """
        corr_ctx = corr(kb_id=kb_id, doc_id=doc_id, run_id=task_id)
        try:
            # One connection, one read: the pre-read row is the authority for
            # both the ready guard and the audit overlay below, so it also
            # replaces the post-update re-read.
            async with self._pool.acquire() as conn:
                doc_row = await doc_repo.get_document(
                    conn, tenant_id=tenant_id, kb_id=kb_id, doc_id=doc_id,
                )
                if not doc_row:
                    await self._finish_work(
                        work, result={"status": "skipped", "reason": "DOC_GONE"}
                    )
                    return
                if doc_row.get("parse_status") == "ready":
                    logger.warning(
                        "parse_consumer: doc %s is already ready, not "
                        "downgrading it to failed on endpoint resolution "
                        "failure (transient) %s", doc_id, corr_ctx,
                    )
                    await self._finish_work(work, result={"status": "done"})
                    return
                trimmed = _truncate_audit_text(error_message)
                await doc_repo.update_parse_status(
                    conn,
                    tenant_id=tenant_id,
                    doc_id=doc_id,
                    parse_status="failed",
                    error_message=trimmed,
                )
                if not task_id:
                    await self._finish_work(
                        work, result={"status": "failed", "error": trimmed}
                    )
                    return
                # Overlay the row we just wrote instead of re-reading it.
                await self._close_task_and_audit(
                    conn, tenant_id=tenant_id, kb_id=kb_id,
                    task_id=task_id,
                    doc_row={**doc_row, "parse_status": "failed",
                             "error_message": trimmed},
                    failed=True,
                    work=work,
                )
        except Exception as exc:  # noqa: BLE001
            logger.exception(
                "parse_consumer: failed to mark doc %s failed / close task "
                "%s: %s %s", doc_id, task_id, exc, corr_ctx,
            )
            await self._finish_work(
                work, result={"status": "error", "error": str(exc)}
            )

    async def _close_task_and_audit(
        self,
        conn: asyncpg.Connection,
        *,
        tenant_id: str,
        kb_id: str,
        task_id: str,
        doc_row: dict[str, Any],
        failed: bool,
        work: dict[str, Any] | None = None,
    ) -> None:
        """Close the kb_operations row and flip the parse-intent audit row.

        The row's operation_type picks the action (kb.reparse → doc.reparse,
        anything else → doc.parse). complete_operation_in_tx's terminal-state
        guard makes this idempotent under at-least-once redelivery: a second
        delivery sees the operation already terminal (closed=False) and
        touches no audit row. Audit failures roll the close back together
        with the audit write — _handle leaves the message unacked and the
        redelivery retries both atomically.

        The audit write is an in-place UPDATE of the intent row written at
        task creation (located via the task_id inside its after_state):
        error_code flips to PARSE_FAILED on failure (stays NULL on success)
        and after_state is JSONB-merged with the terminal parse_status /
        chunk_count. Only if no intent row carries this task_id (rows
        written by an older build, or the audit was skipped at notify
        time) does it fall back to a separate result INSERT so the trail
        still records the outcome.
        """
        async with conn.transaction():
            if work is not None:
                finished = await tenant_lifecycle_repo.finish_tenant_work_in_tx(
                    conn,
                    work_id=str(work["work_id"]),
                    owner_id=str(work.get("owner_id") or ""),
                    epoch=int(work.get("epoch") or 0),
                    result={"status": "failed" if failed else "completed"},
                )
                if finished is None:
                    # A newer delivery took over (epoch bump) or the work is
                    # already unknown; this worker must not close the original
                    # task/audit on top of the new owner.
                    logger.warning(
                        "parse_consumer: stale worker for doc %s task %s; "
                        "skipping task close", doc_row.get("id"), task_id,
                    )
                    return
            task_row = await operation_repo.get_operation(
                conn, tenant_id=tenant_id, operation_id=task_id,
            )
            closed = await operation_repo.complete_operation_in_tx(
                conn,
                tenant_id=tenant_id,
                operation_id=task_id,
                status="failed" if failed else "completed",
            )
            if not closed:
                # Another writer already closed the operation (redelivery
                # race); the audit row was flipped by the first pass.
                return
            task_type = (task_row or {}).get("operation_type") or "kb.parse"
            action = "doc.reparse" if task_type == "kb.reparse" else "doc.parse"
            error_code = "PARSE_FAILED" if failed else None
            error_msg = (
                _truncate_audit_text(str(doc_row.get("error_message") or ""))
                or None
            ) if failed else None
            result_overlay = {
                "parse_status": doc_row.get("parse_status"),
                "chunk_count": doc_row.get("chunk_count"),
                "task_id": task_id,
            }
            updated = await audit_repo.update_parse_result_in_tx(
                conn,
                tenant_id=tenant_id,
                kb_id=kb_id,
                action=action,
                task_id=task_id,
                result_overlay=result_overlay,
                error_code=error_code,
                error_msg=error_msg,
            )
            if updated:
                return
            # Fallback: the intent row (if any) predates the task_id link —
            # keep the old separate result row so the outcome is recorded.
            await audit_repo.insert_audit_in_tx(
                conn,
                tenant_id=tenant_id,
                kb_id=kb_id,
                action=action,
                # NULL actor = internal system actor (parse consumer).
                actor_user_id=None,
                before_state=None,
                after_state={
                    "doc_id": str(doc_row.get("id") or ""),
                    "file_name": doc_row.get("file_name"),
                    "file_type": doc_row.get("file_type"),
                    **result_overlay,
                },
                error_code=error_code,
                error_msg=error_msg,
            )


def build_parse_consumer(
    *,
    nats_client: Any,
    db_pool: asyncpg.Pool,
    orchestrator: _ParseOrchestrator,
    subject: str,
    max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
    inference_service_client: Any | None = None,
    durable: str = PARSE_DURABLE,
) -> ParseConsumer:
    """Factory for constructing a ParseConsumer (called from main.py).

    Kept as a separate function so main.py builds the consumer through a
    single entry point (always on since KB-SPLIT-P4A).
    """
    return ParseConsumer(
        nats_client=nats_client,
        db_pool=db_pool,
        orchestrator=orchestrator,
        subject=subject,
        max_concurrency=max_concurrency,
        inference_service_client=inference_service_client,
        durable=durable,
    )
