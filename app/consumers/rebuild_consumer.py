"""kb-service NATS rebuild consumer (P1 #24, B6).

Consumes messages from ``ani.tasks.kb.rebuild.v1`` (routed there by the
OutboxDispatcher's ``subject_overrides`` for event_type ``kb.rebuild``)
and executes the full-KB re-parse: every ready/failed document in the
KB is reset and re-parsed sequentially.

Transport is a JetStream durable push consumer (ManualAck) on the
ANI_TASKS WorkQueue stream — at-least-once delivery, per the deploy
contract (component-contracts/nats.yaml) and the Go message_bus
Subscribe path. Ack semantics (see app/consumers/jetstream.py):
handler success → Ack, invalid JSON → Ack (poison pill swallowed; the
durable outbox row stays as the operator's source of truth), unhandled
crash → neither Ack nor Nak (silent for ack_wait redelivery — the
redelivery takes over the orphaned operation via acquire_run's
non-terminal re-acquire). While a rebuild runs, an InProgress heartbeat
(ack_wait/3) renews the delivery lease so a long rebuild is never
redelivered mid-run.

Default OFF — started only when ``settings.kb_rebuild_consumer_enabled``
is True (main.py gates startup on this flag, mirroring the parse
consumer rollout).

Design decisions (B6 plan):
  - Serial execution (Semaphore(1), D5): a rebuild is a heavy long job;
    documents are processed one at a time so one rebuild never competes
    with itself for pool connections or rag-engine capacity.
  - Per-document reset (D1): each document is reset via
    ``reset_for_reparse_in_tx`` immediately before its
    ``process_document`` call — NOT in one bulk UPDATE. Queries keep
    being served from the existing (old) chunks/vector index while the
    rebuild runs; the orchestrator's built-in re-entrant cleanup removes
    the old chunks per document.
  - The orchestrator's ready-skip (parse_status == 'ready') would defeat
    the rebuild — the reset to 'pending' happens first, so the skip
    never fires; the orchestrator itself is untouched (zero changes
    below this layer).
  - No checkpoint/resume (D5): a crashed rebuild leaves the kb_operations
    row running (or the KB stuck rebuilding); the client retries with a
    fresh idempotency key (revive semantics: a failed operation is not
    replayed on the same key, SPEC §5.4).

Payload shape (from kb-service outbox_events, RebuildKB servicer)::

    {"kb_id", "tenant_id", "task_id"}

``task_id`` is the id of the kb_operations row written by RebuildKB
(KB-SPLIT-P1B #051 — the shared async_tasks table is no longer written).

Idempotency (at-least-once): a redelivered rebuild message is gated
by ``acquire_run`` (non-terminal → running conditional UPDATE). If the
operation is still pending (first delivery crashed before marking), or
running (consumer died mid-run — the JetStream redelivery itself is the
takeover signal, since a live handler holds the delivery lease via
InProgress heartbeats), the rebuild runs; if the operation is already
terminal, the message is a duplicate and skipped entirely. Within
one run,
``list_documents_for_rebuild`` only returns ready/failed docs, so
already-rebuilt (ready) docs are re-reset and re-parsed — this is
the point of a rebuild. Documents deleted between snapshot and
processing are skipped (reset matches 0 rows / process_document
returns early).

KB status lifecycle: the consumer is the only writer of the
rebuilding → active exit transition (``set_status_in_tx``), in a
``finally`` so a crashed handler still restores the KB to active (the
kb_operations row stays failed; the KB must not stay locked forever).
"""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from typing import Any, Protocol, runtime_checkable

import asyncpg

from app.consumers import jetstream
from app.consumers.runtime_endpoint import (
    RuntimeEndpointResolutionError,
    resolve_inference_service_id,
    resolve_runtime_endpoint,
)
from app.core.config import settings
from app.observability import metrics
from app.observability.correlation import corr
from app.repositories import operation as operation_repo
from app.repositories import document as doc_repo
from app.repositories import knowledge_base as kb_repo
from app.repositories import tenant_lifecycle as tenant_lifecycle_repo

logger = logging.getLogger(__name__)

# D5: serial — one document at a time, no concurrent rebuild documents.
REBUILD_MAX_CONCURRENCY = 1

# JetStream durable identity (Go model-import-worker style constants:
# AckWait 30m — a full-KB rebuild can legitimately take longer than a
# single document parse; MaxDeliver 3 — enough redeliveries for one
# crash-restart cycle, without an endless retry loop; MaxAckPending 1 —
# the durable's delivery backpressure matches the serial handler).
REBUILD_DURABLE = "kb-rebuild-consumer"
REBUILD_ACK_WAIT = 30 * 60          # seconds
REBUILD_MAX_DELIVER = 3


@runtime_checkable
class _ParseOrchestrator(Protocol):
    """Subset of ParseOrchestrator used by the rebuild consumer."""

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


class RebuildConsumer:
    """NATS consumer that executes full-KB rebuilds sequentially.

    Lifecycle mirrors ParseConsumer::

        consumer = RebuildConsumer(
            nats_client=nc, db_pool=pool, orchestrator=parse_orchestrator,
            subject="ani.tasks.kb.rebuild.v1",
        )
        await consumer.start()   # subscribe
        ...
        await consumer.stop()   # unsubscribe + drain in-flight
    """

    def __init__(
        self,
        *,
        nats_client: Any,
        db_pool: asyncpg.Pool,
        orchestrator: _ParseOrchestrator,
        subject: str,
        max_concurrency: int = REBUILD_MAX_CONCURRENCY,
        vector_store: Any | None = None,
        embedder: Any | None = None,
        inference_service_client: Any | None = None,
        durable: str = REBUILD_DURABLE,
    ) -> None:
        self._nats = nats_client
        self._pool = db_pool
        self._orchestrator = orchestrator
        self._subject = subject
        # Per-deployment durable (see config.nats_rebuild_durable): a durable
        # shared across deployments that each own a different database would
        # make them one consume group and drop each other's messages.
        self._durable = durable
        self._max_concurrency = max_concurrency
        # D1 向量自管（issue-056）：注入后在 rebuild 开始时重建 collection
        # （先删后建，schema 维度随当前 embedding 模型）。None = 跳过重建，
        # 退化为逐文档向量替换（orchestrator 内置的 reparse 清理）。
        self._vector_store = vector_store
        # rag-engine Embed 客户端，用于重建前的维度探测；None 时回落
        # env EMBEDDING_DIM。
        self._embedder = embedder
        # Resolves (inference_service_id, tenant_id) → runtime endpoint so
        # rebuild parses direct-connect to the tenant's inference service.
        # Optional: when None (local/unit setups) endpoints stay empty, keeping
        # the pre-resolver behavior. When configured, a resolution failure fails
        # the rebuild operation (issue-004 rejects empty endpoints).
        self._inference_service_client = inference_service_client
        self._subscription = None
        self._semaphore: asyncio.Semaphore | None = None
        self._pending: set[asyncio.Task] = set()
        self._stopped = True
        # S3-KB-CONTROL: owner identity for claimed REBUILD work.
        self._work_owner = f"kb-rebuild:{uuid.uuid4()}"

    async def _resolve_runtime_endpoint(
        self, *, tenant_id: str, inference_service_id: str
    ) -> Any | None:
        """Resolve the runtime snapshot for one inference service version UUID.

        Returns ``None`` when no client is configured or the id is empty.
        Raises ``RuntimeEndpointResolutionError`` when the client is
        configured but cannot resolve the id — the caller must fail the
        rebuild instead of parsing with an empty endpoint (ADR §二-R4-b).
        """
        return await resolve_runtime_endpoint(
            self._inference_service_client,
            tenant_id=tenant_id,
            inference_service_id=inference_service_id,
            component="rebuild_consumer",
        )

    async def start(self) -> None:
        """Subscribe to the rebuild subject and begin consuming."""
        self._stopped = False
        self._semaphore = asyncio.Semaphore(self._max_concurrency)
        js = self._nats.jetstream()
        await jetstream.ensure_ani_tasks_stream(js)
        self._subscription = await jetstream.subscribe_durable(
            js,
            subject=self._subject,
            durable=self._durable,
            cb=self._on_msg,
            ack_wait=REBUILD_ACK_WAIT,
            max_deliver=REBUILD_MAX_DELIVER,
            max_ack_pending=self._max_concurrency,
        )
        logger.info(
            "rebuild_consumer: subscribed to %s (durable=%s)",
            self._subject, self._durable,
        )

    async def stop(self, timeout: float = 5.0) -> None:
        """Unsubscribe and drain in-flight rebuild tasks."""
        self._stopped = True
        if self._subscription is not None:
            try:
                await self._subscription.unsubscribe()
            except Exception:  # noqa: BLE001 — best-effort
                pass
            self._subscription = None
        if self._pending:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*self._pending, return_exceptions=True),
                    timeout=timeout,
                )
            except asyncio.TimeoutError:
                logger.warning(
                    "rebuild_consumer: drain timed out, cancelling %d "
                    "lingering tasks", len(self._pending),
                )
                # cancel-then-await: cancelling only requests interruption;
                # each task is awaited so cleanup (KB restore in finally,
                # ack/nak) actually runs before stop() returns. A bare
                # cancel without await leaves the tasks orphaned on a
                # closing event loop.
                for task in self._pending:
                    task.cancel()
                await asyncio.gather(*self._pending, return_exceptions=True)
            self._pending.clear()

    async def _on_msg(self, msg: Any) -> None:
        """NATS callback: spawn a bounded task per rebuild message."""
        if self._stopped:
            return
        if self._semaphore is None:
            self._semaphore = asyncio.Semaphore(self._max_concurrency)
        task = asyncio.create_task(self._handle(msg))
        self._pending.add(task)
        task.add_done_callback(self._on_task_done)
        metrics.set_consumer_inflight("rebuild", len(self._pending))

    def _on_task_done(self, task: asyncio.Task) -> None:
        """Drop a finished task from ``_pending`` and refresh the gauge."""
        self._pending.discard(task)
        metrics.set_consumer_inflight("rebuild", len(self._pending))

    async def _handle(self, msg: Any) -> None:
        """Process one rebuild message with bounded concurrency.

        JetStream ack policy (ManualAck; see jetstream.py):
          - invalid payload → Ack: it can never succeed on redelivery
            (poison pill); the durable outbox row keeps the audit trail;
          - any normal return of ``process_message`` (including task
            close-outs with status='failed') → Ack: the operation row is
            the source of truth and a redelivery would just gate-skip;
          - unhandled crash → neither Ack nor Nak. The message goes
            silent and JetStream redelivers after ack_wait (30 min) —
            the redelivery is the orphan-takeover signal: acquire_run
            re-acquires the running row and the rebuild re-runs. A Nak
            instead would redeliver immediately and re-run the rebuild
            on a tight loop (bounded only by MaxDeliver) — hammering
            upstreams that may still be down is exactly what the silent
            ack_wait gap avoids.
        """
        async with self._semaphore:  # type: ignore[union-attr]
            # KB-SPLIT-P3C (issue-063): count JetStream redeliveries (the
            # orphan-takeover / lease-expiry signal). Metadata is best-effort.
            try:
                meta = msg.metadata
                if meta is not None and getattr(meta, "num_delivered", 1) > 1:
                    metrics.inc_consumer_retry("rebuild")
            except Exception:  # noqa: BLE001 — metadata is best-effort
                pass
            try:
                payload = json.loads(msg.data.decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError(
                        f"payload is {type(payload).__name__}, expected object"
                    )
            except Exception as exc:  # noqa: BLE001
                logger.error("rebuild_consumer: invalid message payload: %s", exc)
                await jetstream.ack(msg)
                return
            # Renew the JetStream delivery lease while the handler runs
            # (in_progress every ack_wait/3, mirroring the Go heartbeat
            # goroutine) so a long rebuild is never redelivered mid-run.
            heartbeat = asyncio.create_task(
                jetstream.heartbeat_loop(msg, REBUILD_ACK_WAIT / 3)
            )
            try:
                await self.process_message(payload)
                await jetstream.ack(msg)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                logger.exception(
                    "rebuild_consumer: unhandled crash; leaving message "
                    "unacked for ack_wait redelivery (orphan takeover "
                    "via expired lease)"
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

    async def _claim_rebuild_work(
        self, *, tenant_id: str, original_id: str
    ) -> dict[str, Any] | None:
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                return await tenant_lifecycle_repo.claim_tenant_work_in_tx(
                    conn,
                    tenant_id=tenant_id,
                    work_kind="REBUILD",
                    original_id=original_id,
                    owner_id=self._work_owner,
                    epoch=1,
                    # A redelivery may finish work accepted before a Fence;
                    # it must never start a new rebuild under a closed tenant.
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
                "rebuild_consumer: failed to finish work %s: %s",
                work.get("work_id"), exc,
            )

    async def _tenant_is_closing(self, tenant_id: str) -> bool:
        try:
            async with self._pool.acquire() as conn:
                fence = await tenant_lifecycle_repo.get_tenant_fence(
                    conn,
                    tenant_id=tenant_id,
                    scope_key=tenant_lifecycle_repo.tenant_scope_key(),
                )
        except Exception:  # noqa: BLE001 — absence/DB error keeps original work
            return False
        return fence is not None and str(fence.get("state")) != "OPEN"

    async def process_message(self, payload: dict[str, Any]) -> None:
        """Run the full-KB rebuild for one task payload.

        Payload shape (from the RebuildKB outbox event)::

            {"kb_id", "tenant_id", "task_id"}

        Task lifecycle: acquire_run on pickup → complete_operation
        (completed | failed) with the outcome. Per-document progress
        writes died with the shared async_tasks table (ADR 0001 §D4) —
        task progress is visible externally only through outbox events.
        Terminal semantics (B6 plan):
          - all documents failed → status='failed' (client retries with a
            fresh idempotency key);
          - any success → status='completed' with failed_doc_ids in the
            result (partial failure is visible, not silent).
        """
        kb_id = payload.get("kb_id", "")
        tenant_id = payload.get("tenant_id", "")
        task_id = payload.get("task_id") or ""
        # KB-SPLIT-P3C (issue-063): correlation suffix for every log line in
        # this rebuild run (kb-level; per-doc lines extend it with doc_id).
        corr_ctx = corr(kb_id=kb_id, run_id=task_id)
        if not kb_id or not tenant_id:
            logger.error(
                "rebuild_consumer: missing required fields (kb_id=%s tenant_id=%s) %s",
                kb_id, tenant_id, corr_ctx,
            )
            return

        if not task_id:
            # Outbox event published without a task ref (shouldn't happen
            # — RebuildKB always creates the row first). Process anyway;
            # only progress/close-out are skipped.
            logger.warning(
                "rebuild_consumer: no task_id in payload for kb %s; "
                "running rebuild without task tracking %s", kb_id, corr_ctx,
            )

        # S3-KB-CONTROL: claim real work before acquiring/running. A CLOSING
        # tenant refuses a new rebuild; a redelivery takes over a stale lease
        # with an epoch bump so the old worker's finish cannot close the task.
        try:
            work = await self._claim_rebuild_work(
                tenant_id=tenant_id, original_id=task_id or kb_id
            )
        except Exception:
            logger.exception(
                "rebuild_consumer: failed to claim rebuild work for kb %s %s",
                kb_id, corr_ctx,
            )
            raise  # leave unacked for ack_wait redelivery
        work_outcome = str((work or {}).get("_outcome") or "")
        if work_outcome == "closing":
            logger.info(
                "rebuild_consumer: tenant %s is closing; refusing new rebuild "
                "for kb %s and closing task %s", tenant_id, kb_id, task_id,
            )
            if task_id:
                try:
                    async with self._pool.acquire() as conn:
                        async with conn.transaction():
                            await tenant_lifecycle_repo.close_operation_for_tenant_closing_in_tx(
                                conn, tenant_id=tenant_id, operation_id=task_id
                            )
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        "rebuild_consumer: failed to close task %s for "
                        "TENANT_CLOSING: %s", task_id, exc,
                    )
            return
        if work_outcome == "closing_takeover":
            logger.info(
                "rebuild_consumer: tenant %s is closing; taking over the "
                "redelivered rebuild work to close kb %s and task %s",
                tenant_id, kb_id, task_id,
            )
            await self._close_taken_over_work_for_closing(
                tenant_id=tenant_id, task_id=task_id, work=work
            )
            return
        if work_outcome == "already_done":
            logger.warning(
                "rebuild_consumer: rebuild work for kb %s is already done; "
                "closing any leftover task row %s", kb_id, corr_ctx,
            )
            if task_id:
                result = work.get("result") or {}
                status = (
                    "failed"
                    if str(result.get("status") or "") == "failed"
                    else "completed"
                )
                await self._complete(
                    tenant_id, task_id, status=status,
                    result={"duplicate_delivery": True},
                    failed_doc_ids=[],
                    work=work,
                )
            return
        if work_outcome in ("in_flight", "unknown"):
            logger.warning(
                "rebuild_consumer: rebuild work for kb %s is %s; not starting "
                "another run %s", kb_id, work_outcome, corr_ctx,
            )
            return

        # 1. mark the operation running (no-op without a task_id). The
        #    conditional UPDATE (non-terminal → running) is the idempotency
        #    gate for at-least-once redelivery: a duplicate delivery finds
        #    the operation already completed/failed and returns False —
        #    skip BEFORE entering the try/finally so we neither re-run
        #    the rebuild nor touch the KB status transition. A 'running'
        #    row re-acquires: the redelivery proves the previous consumer
        #    died (a live handler holds the delivery lease via heartbeats).
        if task_id:
            try:
                async with self._pool.acquire() as conn:
                    marked = await operation_repo.acquire_run(
                        conn, tenant_id=tenant_id, operation_id=task_id
                    )
            except Exception as exc:  # noqa: BLE001
                logger.exception(
                    "rebuild_consumer: acquire_run failed for operation %s: %s",
                    task_id, exc,
                )
            else:
                if not marked:
                    logger.warning(
                        "rebuild_consumer: operation %s for kb %s is already "
                        "terminal (duplicate delivery or already processed); "
                        "skipping rebuild %s", task_id, kb_id, corr_ctx,
                    )
                    await self._finish_work(
                        work,
                        result={"status": "skipped", "reason": "OPERATION_TERMINAL"},
                    )
                    return

        kb_restored = False
        failed_doc_ids: list[str] = []
        succeeded = 0
        stopped_by_close = False
        try:
            # 2. resolve KB metadata (vector store / embedding model /
            #    chunk_size drive every document parse).
            async with self._pool.acquire() as conn:
                kb_row = await kb_repo.get_kb(
                    conn, tenant_id=tenant_id, kb_id=kb_id
                )
            if not kb_row:
                logger.warning(
                    "rebuild_consumer: kb %s not found, skipping rebuild %s",
                    kb_id, corr_ctx,
                )
                if task_id:
                    await self._complete(
                        tenant_id, task_id, status="failed",
                        result={"error": "knowledge base not found"},
                        failed_doc_ids=[],
                        work=work,
                    )
                return
            vector_store_id = str(kb_row.get("vector_store_id") or "")
            # Legacy config names, only used when no resolver client is
            # configured (local/unit setups keep the pre-existing behavior).
            embedding_model = str(kb_row.get("embedding_model") or "")
            generate_model = str(kb_row.get("default_inference_service") or "")
            chunk_size = kb_row.get("chunk_size")
            if chunk_size is None:
                chunk_size = 1024  # NOT NULL column; defensive fallback
            if not vector_store_id:
                logger.error(
                    "rebuild_consumer: kb %s has no vector_store_id, "
                    "skipping rebuild %s", kb_id, corr_ctx,
                )
                if task_id:
                    await self._complete(
                        tenant_id, task_id, status="failed",
                        result={"error": "kb has no vector_store_id"},
                        failed_doc_ids=[],
                        work=work,
                    )
                return

            # Resolve the inference service version UUIDs (payload v3 → KB
            # column → legacy model name via kb_inference_service_mapping →
            # env fallback → explicit failure). Missing mapping fails the
            # rebuild instead of silently switching models.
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
                    "rebuild_consumer: failing rebuild of kb %s: %s %s",
                    kb_id, exc, corr_ctx,
                )
                if task_id:
                    await self._complete(
                        tenant_id, task_id, status="failed",
                        result={"error": str(exc)}, failed_doc_ids=[],
                        work=work,
                    )
                return

            # Resolve the tenant's inference-service endpoints per version:
            # embedding for the write path, chat for document summaries. The
            # canonical served_model_name replaces the config name for the
            # OpenAI request body.
            #
            # ORDERING (critical): resolution must precede the destructive
            # collection recreate below. A resolver failure after
            # recreate_collection would leave the KB with an empty collection
            # and no documents refilled — silent vector data loss.
            #
            # Embedding is on the required path: a resolver failure fails the
            # whole rebuild (ADR §二-R4-b — #004 rejects empty endpoints with
            # INVALID_ARGUMENT), leaving the KB status to the finally block.
            # Chat is best-effort (summary only): its failure skips summaries.
            try:
                resolved_embed = await self._resolve_runtime_endpoint(
                    tenant_id=tenant_id,
                    inference_service_id=embedding_service_id,
                )
            except RuntimeEndpointResolutionError as exc:
                logger.error(
                    "rebuild_consumer: failing rebuild of kb %s: %s %s",
                    kb_id, exc, corr_ctx,
                )
                if task_id:
                    await self._complete(
                        tenant_id, task_id, status="failed",
                        result={"error": str(exc)}, failed_doc_ids=[],
                        work=work,
                    )
                return
            embed_runtime_endpoint = resolved_embed.base_url if resolved_embed else ""
            resolved_embed_model = (
                resolved_embed.served_model_name if resolved_embed
                else embedding_model
            )

            generate_runtime_endpoint, resolved_generate_model = "", ""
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
                    "rebuild_consumer: skipping summaries for kb %s: %s %s",
                    kb_id, exc, corr_ctx,
                )
            if resolved_generate_model == "" and generate_runtime_endpoint == "":
                # No resolver configured (local/unit setup): keep the legacy
                # KB config name so the orchestrator behaves exactly as before.
                resolved_generate_model = generate_model

            # 2b. D1 向量自管（issue-056）：rebuild 重建 collection — 先删后建，
            #     schema 维度随当前 embedding 模型探测（失败回落 env
            #     EMBEDDING_DIM），随后逐文档重新灌入。探测必须带上解析出的
            #     runtime endpoint 与 canonical 模型名：rag-engine R4-b 对空
            #     端点返回 INVALID_ARGUMENT，否则探测必然失败、每次都回落
            #     EMBEDDING_DIM。重建失败直接终止本次 rebuild（任务 failed，
            #     KB 状态经 finally 恢复 active）；不继续解析，避免旧向量被删
            #     后文档半新半旧。
            # S3-KB-CONTROL: never start the destructive collection recreate
            # after a close fence. The rebuild was accepted before Fence, but
            # this phase is the new external mutation; stop here and let the
            # close worker own disposal.
            if await self._tenant_is_closing(tenant_id):
                logger.info(
                    "rebuild_consumer: tenant %s closing; stopping rebuild of "
                    "kb %s before collection recreate %s",
                    tenant_id, kb_id, corr_ctx,
                )
                if task_id:
                    await self._complete(
                        tenant_id, task_id, status="failed",
                        result={"error": "TENANT_CLOSING",
                                "stopped_by_close": True},
                        failed_doc_ids=[],
                        work=work,
                    )
                return

            if self._vector_store is not None:
                dim = 0
                try:
                    if self._embedder is not None:
                        _, dim = await self._embedder.embed(
                            texts=["dimension probe"],
                            model=resolved_embed_model,
                            runtime_endpoint=embed_runtime_endpoint,
                        )
                except Exception as exc:  # noqa: BLE001 — 探测仅降级
                    logger.warning(
                        "rebuild_consumer: embedding dimension probe failed "
                        "(kb=%s service=%s), falling back to "
                        "KB_EMBEDDING_DIM=%s: %s",
                        kb_id, embedding_service_id, settings.embedding_dim, exc,
                    )
                if dim <= 0:
                    dim = settings.embedding_dim
                try:
                    await self._vector_store.recreate_collection(
                        name=vector_store_id, dim=dim
                    )
                    logger.info(
                        "rebuild_consumer: recreated milvus collection %s "
                        "(dim=%d) for kb %s %s",
                        vector_store_id, dim, kb_id, corr_ctx,
                    )
                except Exception as exc:  # noqa: BLE001
                    logger.error(
                        "rebuild_consumer: milvus collection recreate failed "
                        "for kb %s: %s %s", kb_id, exc, corr_ctx,
                    )
                    if task_id:
                        await self._complete(
                            tenant_id, task_id, status="failed",
                            result={"error": f"milvus collection recreate failed: {exc}"},
                            failed_doc_ids=[],
                            work=work,
                        )
                    return

            # 3. snapshot eligible doc ids (ready/failed, soft-deleted
            #    excluded). Later deletions are skipped per-doc below.
            async with self._pool.acquire() as conn:
                doc_ids = await doc_repo.list_documents_for_rebuild(
                    conn, tenant_id=tenant_id, kb_id=kb_id
                )
            total = len(doc_ids)
            logger.info(
                "rebuild_consumer: rebuilding kb %s (%d documents) %s",
                kb_id, total, corr_ctx,
            )

            # 4. sequential per-document rebuild (D1: reset then parse —
            #    the reset makes the orchestrator's ready-skip inert).
            for idx, doc_id in enumerate(doc_ids, start=1):
                if await self._tenant_is_closing(tenant_id):
                    stopped_by_close = True
                    logger.info(
                        "rebuild_consumer: tenant %s closing; stopping rebuild "
                        "of kb %s at document %s %s",
                        tenant_id, kb_id, doc_id,
                        corr(kb_id=kb_id, doc_id=doc_id, run_id=task_id),
                    )
                    break
                doc_ctx = corr(kb_id=kb_id, doc_id=doc_id, run_id=task_id)
                async with self._pool.acquire() as conn:
                    doc_row = await doc_repo.get_document(
                        conn, tenant_id=tenant_id, kb_id=kb_id, doc_id=doc_id,
                    )
                if not doc_row:
                    # Deleted between snapshot and processing — skip.
                    logger.info(
                        "rebuild_consumer: doc %s vanished, skipping %s",
                        doc_id, doc_ctx,
                    )
                    continue
                # Re-check eligibility: the doc may have been deleted
                # (soft-deleted marker) or gone mid-pipeline after the
                # snapshot; both are out of rebuild scope.
                status = doc_row.get("parse_status")
                if status not in ("ready", "failed"):
                    logger.info(
                        "rebuild_consumer: doc %s parse_status=%s (mid-pipeline?), "
                        "skipping %s", doc_id, status, doc_ctx,
                    )
                    continue

                # Reset (own transaction) then parse. The reset clears the
                # ready state so process_document's skip never fires.
                async with self._pool.acquire() as conn:
                    async with conn.transaction():
                        reset = await doc_repo.reset_for_reparse_in_tx(
                            conn, tenant_id=tenant_id, kb_id=kb_id, doc_id=doc_id,
                        )
                if not reset:
                    logger.info(
                        "rebuild_consumer: doc %s reset matched 0 rows, "
                        "skipping %s", doc_id, doc_ctx,
                    )
                    continue

                try:
                    await self._orchestrator.process_document(
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_id=doc_id,
                        storage_path=str(doc_row.get("storage_path") or ""),
                        file_name=str(doc_row.get("file_name") or ""),
                        file_type=str(doc_row.get("file_type") or ""),
                        chunk_size=int(chunk_size),
                        vector_store_id=vector_store_id,
                        embedding_model=resolved_embed_model,
                        generate_model=resolved_generate_model,
                        embed_runtime_endpoint=embed_runtime_endpoint,
                        generate_runtime_endpoint=generate_runtime_endpoint,
                        run_id=task_id,
                    )
                    succeeded += 1
                except Exception as exc:  # noqa: BLE001 — per-doc isolation
                    # The orchestrator swallows its own errors (writes
                    # failed); this catches transport-level failures only.
                    logger.exception(
                        "rebuild_consumer: rebuild parse failed for doc %s: %s %s",
                        doc_id, exc, doc_ctx,
                    )
                    failed_doc_ids.append(doc_id)
        finally:
            # 6. restore the KB to active — MUST run even on crash paths,
            #    otherwise the KB stays locked (rebuilding) forever.
            #    Wrapped in a transaction: set_status_in_tx is an in_tx
            #    repo function (does NOT open its own transaction), so the
            #    caller must supply the tx block it participates in (#054:
            #    the old "RLS context needs a tx block" rationale is gone —
            #    set_tenant_context is a pure validator now; the tx remains
            #    the right shape for an in_tx function).
            try:
                async with self._pool.acquire() as conn:
                    async with conn.transaction():
                        restored = await kb_repo.set_status_in_tx(
                            conn,
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            from_status="rebuilding",
                            to_status="active",
                        )
                kb_restored = restored
                if not restored:
                    logger.warning(
                        "rebuild_consumer: kb %s was not in 'rebuilding' "
                        "on exit (deleted or already active); no restore "
                        "needed %s", kb_id, corr_ctx,
                    )
            except Exception:  # noqa: BLE001 — best-effort restore
                logger.exception(
                    "rebuild_consumer: failed to restore kb %s to active; "
                    "it stays rebuilding (operator intervention needed) %s",
                    kb_id, corr_ctx,
                )

        # 7. terminal task state (after the finally-side KB restore so the
        #    KB is active by the time the client polls the task).
        if task_id:
            if stopped_by_close:
                status = "failed"
            else:
                status = (
                    "failed"
                    if (failed_doc_ids and succeeded == 0)
                    else "completed"
                )
            await self._complete(
                tenant_id, task_id, status=status,
                result={
                    "total": len(failed_doc_ids) + succeeded,
                    "succeeded": succeeded,
                    "failed_doc_ids": failed_doc_ids,
                    **({"stopped_by_close": True} if stopped_by_close else {}),
                },
                failed_doc_ids=failed_doc_ids,
                work=work,
            )
        logger.info(
            "rebuild_consumer: kb %s rebuild done (succeeded=%d failed=%d "
            "kb_restored=%s) %s",
            kb_id, succeeded, len(failed_doc_ids), kb_restored, corr_ctx,
        )

    async def _close_taken_over_work_for_closing(
        self, *, tenant_id: str, task_id: str, work: dict[str, Any]
    ) -> None:
        """Close the original task and the work taken over after a Fence.

        Both terminal records commit in one transaction and only then does
        _handle ACK the message. Failures propagate so the message stays
        unacked for a redelivery (which sees DONE or takes over again).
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

    async def _complete(
        self,
        tenant_id: str,
        task_id: str,
        *,
        status: str,
        result: dict[str, Any],
        failed_doc_ids: list[str],
        work: dict[str, Any] | None = None,
    ) -> None:
        """Close the original work row and the kb_operations task atomically."""
        try:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    if work is not None:
                        finished = await tenant_lifecycle_repo.finish_tenant_work_in_tx(
                            conn,
                            work_id=str(work["work_id"]),
                            owner_id=str(work.get("owner_id") or ""),
                            epoch=int(work.get("epoch") or 0),
                            result={
                                "status": status,
                                "failed_doc_ids": failed_doc_ids,
                            },
                        )
                        if finished is None:
                            logger.warning(
                                "rebuild_consumer: stale worker for task %s; "
                                "skipping task close", task_id,
                            )
                            return
                    await operation_repo.complete_operation_in_tx(
                        conn,
                        tenant_id=tenant_id,
                        operation_id=task_id,
                        result=result,
                        status=status,
                    )
        except Exception as exc:  # noqa: BLE001
            logger.exception(
                "rebuild_consumer: failed to close task %s (%d failed docs): %s %s",
                task_id, len(failed_doc_ids), exc, corr(run_id=task_id),
            )


def build_rebuild_consumer(
    *,
    nats_client: Any,
    db_pool: asyncpg.Pool,
    orchestrator: _ParseOrchestrator,
    subject: str,
    max_concurrency: int = REBUILD_MAX_CONCURRENCY,
    vector_store: Any | None = None,
    embedder: Any | None = None,
    inference_service_client: Any | None = None,
    durable: str = REBUILD_DURABLE,
) -> RebuildConsumer:
    """Factory for constructing a RebuildConsumer (called from main.py).

    Kept as a separate function so main.py can conditionally build the
    consumer only when ``settings.kb_rebuild_consumer_enabled`` is True.
    """
    return RebuildConsumer(
        nats_client=nats_client,
        db_pool=db_pool,
        orchestrator=orchestrator,
        subject=subject,
        max_concurrency=max_concurrency,
        vector_store=vector_store,
        embedder=embedder,
        inference_service_client=inference_service_client,
        durable=durable,
    )
