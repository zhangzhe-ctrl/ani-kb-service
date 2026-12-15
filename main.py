"""ANI kb-service entrypoint (SPEC §2.4).

Starts the KBService gRPC server on the configured port. FastAPI is exposed
alongside for health/readiness; business RPCs are served over gRPC.

US-010 wires the async DB pool, the outbox dispatcher (polls outbox_events and
publishes to NATS `ani.tasks.kb.parse.v2`), and the Valkey session cache factory.

Startup order:
  1. start the dedicated gRPC event loop on a background thread
  2. build the asyncpg pool **on the gRPC loop** (asyncpg connections bind to
     the event loop they were created on; gRPC servicer methods run on
     ThreadPoolExecutor threads and submit coroutines to the gRPC loop via
     run_coroutine_threadsafe, so the pool must live on that same loop)
  3. build a second asyncpg pool on the uvicorn loop for the outbox dispatcher
     (the dispatcher runs as a background task on the uvicorn loop)
  4. connect NATS (best-effort; service still starts if NATS is down)
  5. start the outbox dispatcher coroutine on the uvicorn loop
  6. start the gRPC server in a background thread, passing the gRPC-loop pool
     to the servicer so DB-backed RPCs work in production
"""
import asyncio
import logging
import os
import sys
import urllib.parse
from concurrent import futures
from contextlib import asynccontextmanager
from typing import Any

import asyncpg
import grpc
import uvicorn
from fastapi import FastAPI, Response

# Make both the kb-service package root (for `app.*` imports) and the
# generated stubs root (for top-level `common.v1` / `kb.v1` imports used by
# the protoc-generated grpc code) importable regardless of CWD.
_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)                       # so `import app...` works
sys.path.insert(0, os.path.join(_HERE, "app", "generated"))  # so `import common.v1` / `kb.v1` works

from app.api import grpc_server as _grpc_server_module
from app.api.grpc_auth import KBLifecycleAuthInterceptor
from app.api.grpc_server import KBServiceServicer, _start_grpc_loop
from app.core.config import settings
from app.generated.kb.v1 import kb_service_pb2_grpc as pb_grpc
from app.generated.kb.v1 import tenant_lifecycle_pb2_grpc as lifecycle_grpc
from app.observability import metrics
from app.services.tenant_lifecycle import (
    TenantKBLifecycleServicer,
    TenantLifecycleService,
)

logger = logging.getLogger(__name__)

# Upper bound on the *initial* NATS connect inside the lifespan. nats-py's
# default is to reconnect for ~120s (60 attempts × 2s) before giving up, which
# blocks uvicorn from binding :8002 when NATS is unreachable. NATS downtime is
# an in-design degradation (ADR 0001 §一-1.3), so startup must not wait on it.
_NATS_STARTUP_TIMEOUT_SECONDS = 5.0

# Process-global resources, initialized in the lifespan and referenced by
# /readyz so health reflects real component availability.
_db_pool: asyncpg.Pool | None = None        # gRPC-loop pool (servicer)
_outbox_pool: asyncpg.Pool | None = None    # uvicorn-loop pool (outbox dispatcher)
_outbox_dispatcher = None
_nats_client = None
_session_cache = None
_grpc_server: grpc.Server | None = None
_parse_consumer = None                       # Plan step 6: NATS consumer
_rebuild_consumer = None                     # P1 #24: rebuild NATS consumer
_rag_engine_grpc = None                      # Plan step 6: rag-engine gRPC client (parse consumer, uvicorn loop)
_query_rag_engine_grpc = None                 # Query path client (dedicated gRPC loop)
_inference_service_grpc = None                # inference-service client (parse/rebuild, uvicorn loop)
_query_inference_service_grpc = None          # Query path inference-service client (dedicated gRPC loop)
_lifecycle_drain_task: asyncio.Task | None = None  # S3-KB-CONTROL drain reconciler


async def _build_pool() -> asyncpg.Pool:
    """Build the asyncpg pool for the outbox dispatcher + parse consumer (uvicorn loop).

    Pool sizing: the outbox dispatcher uses 1 connection per poll iteration.
    The parse consumer also draws from this pool — each concurrent message
    needs 1 connection for the doc/kb metadata lookup, and the orchestrator
    (running within the same task) acquires connections sequentially for
    status updates and chunk writes. With consumer ``max_concurrency=4``,
    the worst case is 4 concurrent consumer/orchestrator connections + 1
    dispatcher connection = 5. ``max_size=10`` leaves headroom for the
    sequential orchestrator ``acquire()`` calls that may overlap with new
    consumer messages arriving.

    Timeouts: the DB is remote (NodePort/LB in front of the PG pod). Idle
    pooled connections can be silently dropped by the middlebox — a query
    on a dead socket writes fine and then waits forever for bytes that
    never arrive, with NO error surfaced (default command_timeout=None).
    This hung the outbox dispatcher permanently after its first idle gap:
    the loop was alive but stuck on ``await`` inside list_undispatched,
    so events stopped being published with zero log output.
    ``command_timeout`` bounds each query (asyncpg closes the dead
    connection on timeout; the next acquire gets a fresh one), and
    ``timeout`` bounds pool acquisition itself.
    """
    return await asyncpg.create_pool(
        dsn=settings.database_url,
        min_size=1,
        max_size=10,
        # Bound every query on this pool to 30s: a silently-dropped idle
        # connection turns "hang forever" into a TimeoutError → dispatcher
        # backoff → retry on a fresh connection.
        command_timeout=30.0,
        # Bound pool acquisition to 10s so a fully-leaked pool surfaces as
        # an error instead of an unbounded wait.
        timeout=10.0,
    )


def _build_grpc_pool() -> asyncpg.Pool:
    """Build the asyncpg pool on the dedicated gRPC event loop.

    asyncpg connections bind to the event loop they were created on. gRPC
    servicer methods run on ThreadPoolExecutor threads and submit coroutines
    to the gRPC loop via run_coroutine_threadsafe, so the pool must be created
    on that same loop to avoid "Future attached to a different loop" errors.
    """
    import asyncpg as _asyncpg

    async def _create():
        # Same remote-PG timeouts as _build_pool: idle connections silently
        # dropped by the NodePort/LB must surface as TimeoutError (→ RPC
        # error) instead of hanging the servicer coroutine forever.
        return await _asyncpg.create_pool(
            dsn=settings.database_url,
            min_size=2,
            max_size=10,
            command_timeout=30.0,
            timeout=10.0,
        )

    loop = _grpc_server_module._grpc_loop
    future = asyncio.run_coroutine_threadsafe(_create(), loop)
    return future.result()


async def _build_nats_client():
    """Connect to NATS for the outbox dispatcher; return None on failure.

    The outbox dispatcher publishes parse tasks to NATS. If NATS is
    unavailable at startup, the service still starts: events accumulate in
    outbox_events and are dispatched once NATS recovers (SPEC §7.3).
    """
    try:
        from nats import connect as nats_connect

        # Bounded startup: nats-py retries the initial connect (60 attempts ×
        # 2s by default), so an unreachable NATS_URL would block connect() for
        # ~120s *inside* the lifespan, delaying uvicorn from binding :8002 (and
        # the gRPC server startup). Startup must not depend on NATS (ADR 0001
        # §一-1.3: NATS being down is an in-design degradation), so only the
        # *initial* connect is capped by the wait_for() below: on timeout we
        # cancel and return None → the outbox dispatcher is not started, events
        # accumulate in kb_outbox_events, and are dispatched once the process
        # is restarted with NATS reachable (SPEC §7.3).
        nc = await asyncio.wait_for(
            nats_connect(
                settings.nats_url,
                name="kb-service-outbox",
                # Keepalive: ping the server every 30s (3 missed pings → reconnect).
                # Without this an idle NATS TCP connection can be silently dropped
                # by the NodePort/LB and the outbox dispatcher hangs forever on
                # publish with no error and no reconnect.
                ping_interval=30,
                max_outstanding_pings=3,
                # Never give up reconnecting (nats-py -1 = retry forever).
                # The default budget is 60 attempts × 2s ≈ 120s; a NATS pod
                # restart that outlasts it flips the client to CLOSED
                # permanently, and every later publish raises
                # ConnectionClosedError — the outbox dispatcher then never
                # publishes again, so documents stay parse_status=pending
                # forever (observed: NATS down 02:47–02:59 → 5 kb.parse
                # events stuck). With an unbounded budget the client keeps
                # retrying and nats-py re-subscribes the consumers
                # automatically once the server is back, so the backlog
                # drains on its own. The initial connect stays bounded by
                # the wait_for() above.
                max_reconnect_attempts=-1,
                connect_timeout=2,
            ),
            timeout=_NATS_STARTUP_TIMEOUT_SECONDS,
        )
        return nc
    except Exception as e:  # noqa: BLE001 — NATS is best-effort at startup
        logger.warning(
            "NATS connect failed within %.0fs; outbox dispatcher disabled "
            "(events queue until restart): %s",
            _NATS_STARTUP_TIMEOUT_SECONDS, e,
        )
        return None


def _build_session_cache():
    """Build a singleton SessionCache from settings; None if Valkey unavailable.

    Query degrades to DB-only persistence when Valkey is down (SPEC §7.3).
    Built once at startup so each Query RPC reuses the same connection pool
    instead of constructing a new Valkey client per call.

    The Valkey client is created on the dedicated gRPC event loop because
    valkey.asyncio connections bind to the event loop they were created on,
    and SessionCache.append_message is called from the gRPC servicer (which
    runs on the gRPC loop).

    Note: valkey.asyncio.from_url() and SessionCache.__init__ do NOT open
    connections (lazy connect on first command), so a construction failure
    here does not leak a connection pool — no explicit close is needed in
    the error path.
    """
    try:
        import valkey.asyncio

        from app.session.cache import SessionCache

        async def _create():
            client = valkey.asyncio.from_url(settings.valkey_url, decode_responses=False)
            return SessionCache(valkey=client)

        loop = _grpc_server_module._grpc_loop
        future = asyncio.run_coroutine_threadsafe(_create(), loop)
        return future.result()
    except Exception as e:  # noqa: BLE001 — best-effort cache wiring
        logger.warning("Valkey session cache unavailable (Query will be DB-only): %s", e)
        return None


def _grpc_server_credentials() -> grpc.ServerCredentials:
    """Load the single KB gRPC server identity and require a client certificate."""
    ca_file = (settings.grpc_tls_ca_file or "").strip()
    cert_file = (settings.grpc_tls_cert_file or "").strip()
    key_file = (settings.grpc_tls_key_file or "").strip()
    if not (ca_file and cert_file and key_file):
        raise RuntimeError("KB gRPC TLS material is not configured")
    try:
        with open(ca_file, "rb") as handle:
            client_ca = handle.read()
        with open(cert_file, "rb") as handle:
            certificate = handle.read()
        with open(key_file, "rb") as handle:
            private_key = handle.read()
    except OSError as exc:
        raise RuntimeError("KB gRPC TLS material is unreadable") from exc
    return grpc.ssl_server_credentials(
        ((private_key, certificate),),
        root_certificates=client_ca,
        require_client_auth=True,
    )


def _start_grpc_server(
    pool: asyncpg.Pool,
    session_cache=None,
    retrieve_service_factory=None,
    rag_engine_grpc_client_factory=None,
    inference_service_client_factory=None,
) -> grpc.Server:
    """Start the gRPC server (blocking call done in a background thread).

    The pool must be created on the dedicated gRPC event loop (see
    _build_grpc_pool) so asyncpg connections don't cross event loops.
    """
    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=10),
        interceptors=(KBLifecycleAuthInterceptor(),),
    )
    pb_grpc.add_KBServiceServicer_to_server(
        KBServiceServicer(
            pool=pool,
            session_cache_factory=lambda: session_cache,
            retrieve_service_factory=retrieve_service_factory,
            rag_engine_grpc_client_factory=rag_engine_grpc_client_factory,
            inference_service_client_factory=inference_service_client_factory,
        ),
        server,
    )
    # S3-KB-CONTROL/S3-KB-DATA: trusted governance:tenant-space lifecycle
    # surface, sharing the same connection/client infrastructure as KBService.
    lifecycle_service = TenantLifecycleService(
        pool=pool, session_cache=session_cache
    )
    lifecycle_grpc.add_TenantKBLifecycleServiceServicer_to_server(
        TenantKBLifecycleServicer(lifecycle_service), server
    )
    bound_port = server.add_secure_port(
        f"[::]:{settings.grpc_port}", _grpc_server_credentials()
    )
    if bound_port == 0:
        raise RuntimeError("KB gRPC secure port binding failed")
    server.start()
    return server


async def _run_drain_reconciler(service: TenantLifecycleService) -> None:
    """Advance accepted Drain/Dispose lifecycle commands.

    Drain cannot report DRAINED until every original KB_CREATE collection
    result, parse/rebuild/query work and signed upload window is converged.
    DisposeTenantKB must then finish the persisted per-KB catalog/vector/
    object phases after a process restart. GetComponentCommand stays
    read-only, so this worker performs the periodic re-evaluation/continuation.
    """
    while True:
        try:
            await service.reconcile_drains()
            await service.reconcile_disposals()
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 — one bad tenant must not stop others
            logger.exception("tenant lifecycle reconciler failed")
        await asyncio.sleep(5.0)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage DB pools + NATS + outbox dispatcher + gRPC server lifecycle."""
    global _db_pool, _outbox_pool, _outbox_dispatcher, _nats_client, _session_cache, _grpc_server
    global _parse_consumer, _rag_engine_grpc, _query_rag_engine_grpc, _rebuild_consumer
    global _inference_service_grpc, _query_inference_service_grpc
    global _lifecycle_drain_task

    # 1. start the dedicated gRPC event loop on a background thread
    _start_grpc_loop()

    # 2. build the asyncpg pool on the gRPC loop (for gRPC servicer RPCs)
    _db_pool = _build_grpc_pool()

    # 3. build a separate asyncpg pool on the uvicorn loop (for outbox dispatcher)
    _outbox_pool = await _build_pool()

    # 4. connect NATS (best-effort)
    _nats_client = await _build_nats_client()
    _session_cache = _build_session_cache()
    if _nats_client is not None:
        # KB-SPLIT-P4A (ADR 0001 §一-1.3): the parse consumer is always on —
        # v2 is the sole parse path (no flag gate, no v1 fallback). It
        # dispatches parse messages to ParseOrchestrator.process_document.
        #
        # ORDERING (critical): the consumer must subscribe BEFORE the
        # outbox dispatcher starts publishing. NATS core has no message
        # persistence — a publish that happens before this process's
        # SUB interest is registered server-side is silently dropped.
        # With the reverse order, events from the startup backlog sweep
        # (the dispatcher's first poll fires immediately) are lost and
        # documents stay parse_status=pending forever.
        try:
            from app.consumers.parse_consumer import build_parse_consumer
            from app.rag_engine.client import RagEngineGRPCClient
            from app.services.parse_orchestrator import ParseOrchestrator
            from app.object_store import get_default_object_store
            from app.vector_store import get_default_vector_store

            _rag_engine_grpc = RagEngineGRPCClient(
                addr=settings.rag_engine_grpc_addr
            )
            # inference-service client for resolving per-model runtime
            # endpoints. Built on the uvicorn loop (its channel is created
            # lazily on first use, inside a consumer task) so it stays
            # loop-safe alongside the parse/rebuild consumers.
            if _inference_service_grpc is None:
                from app.inference_service.client import (
                    InferenceServiceGRPCClient,
                )
                _inference_service_grpc = InferenceServiceGRPCClient(
                    addr=settings.inference_service_grpc_addr,
                    tls_name=settings.inference_service_tls_name,
                    cert_dir=settings.inference_mtls_cert_dir,
                )
            orchestrator = ParseOrchestrator(
                db_pool=_outbox_pool,
                rag_engine_client=_rag_engine_grpc,
                vector_store=get_default_vector_store(),
                object_store=get_default_object_store(),
            )
            _parse_consumer = build_parse_consumer(
                nats_client=_nats_client,
                db_pool=_outbox_pool,
                orchestrator=orchestrator,
                subject=settings.nats_parse_subject_v2,
                inference_service_client=_inference_service_grpc,
                durable=settings.nats_parse_durable,
            )
            await _parse_consumer.start()
            logger.info(
                "parse consumer started (subject=%s durable=%s)",
                settings.nats_parse_subject_v2, settings.nats_parse_durable,
            )
        except Exception:  # noqa: BLE001 — best-effort, service still starts
            logger.exception("parse consumer failed to start (continuing)")
            _parse_consumer = None

        # P1 #24: rebuild consumer. Subscribes BEFORE the dispatcher
        # starts (same NATS no-persistence ordering rule as the parse
        # consumer). Builds its own ParseOrchestrator instance (cheap —
        # it holds no mutable state, only pool/client refs); the shared
        # RagEngineGRPCClient channel below is loop-safe on this uvicorn
        # loop.
        if settings.kb_rebuild_consumer_enabled:
            try:
                from app.consumers.rebuild_consumer import build_rebuild_consumer
                from app.rag_engine.client import RagEngineGRPCClient
                from app.services.parse_orchestrator import ParseOrchestrator
                from app.object_store import get_default_object_store
                from app.vector_store import get_default_vector_store

                if _rag_engine_grpc is None:
                    _rag_engine_grpc = RagEngineGRPCClient(
                        addr=settings.rag_engine_grpc_addr
                    )
                if _inference_service_grpc is None:
                    from app.inference_service.client import (
                        InferenceServiceGRPCClient,
                    )
                    _inference_service_grpc = InferenceServiceGRPCClient(
                        addr=settings.inference_service_grpc_addr,
                        tls_name=settings.inference_service_tls_name,
                        cert_dir=settings.inference_mtls_cert_dir,
                    )
                rebuild_orchestrator = ParseOrchestrator(
                    db_pool=_outbox_pool,
                    rag_engine_client=_rag_engine_grpc,
                    vector_store=get_default_vector_store(),
                    object_store=get_default_object_store(),
                )
                _rebuild_consumer = build_rebuild_consumer(
                    nats_client=_nats_client,
                    db_pool=_outbox_pool,
                    orchestrator=rebuild_orchestrator,
                    subject=settings.nats_rebuild_subject,
                    # D1 向量自管（issue-056）：rebuild 开始时重建 collection，
                    # 维度探测复用 uvicorn loop 的 rag-engine 客户端。
                    vector_store=get_default_vector_store(),
                    embedder=_rag_engine_grpc,
                    inference_service_client=_inference_service_grpc,
                    durable=settings.nats_rebuild_durable,
                )
                await _rebuild_consumer.start()
                logger.info(
                    "rebuild consumer started (subject=%s durable=%s)",
                    settings.nats_rebuild_subject, settings.nats_rebuild_durable,
                )
            except Exception:  # noqa: BLE001 — best-effort, service still starts
                logger.exception("rebuild consumer failed to start (continuing)")
                _rebuild_consumer = None

        from app.outbox.dispatcher import OutboxDispatcher

        # KB-SPLIT-P4A (ADR 0001 §一-1.3): the parse subject is fixed to v2
        # (consumed by app/consumers/parse_consumer.py); the v1 subject and
        # the flag switch are not carried over.
        _outbox_dispatcher = OutboxDispatcher(
            pool=_outbox_pool,
            nats_client=_nats_client,
            subject=settings.nats_parse_subject_v2,
            # P1 #24: route rebuild outbox events to the dedicated
            # rebuild subject — the rebuild consumer is gated by its own
            # flag, and the events stay queued in the outbox
            # (at-least-once) until it is enabled.
            subject_overrides={
                "kb.rebuild": settings.nats_rebuild_subject,
            },
        )
        _outbox_dispatcher.start()
        logger.info(
            "outbox dispatcher started (subject=%s)",
            settings.nats_parse_subject_v2,
        )

    # S3-KB-CONTROL: periodic Drain reconciler on the uvicorn loop. It uses
    # the outbox pool (same DB) and only advances lifecycle command rows.
    _lifecycle_drain_task = asyncio.create_task(
        _run_drain_reconciler(TenantLifecycleService(pool=_outbox_pool)),
        name="kb-tenant-drain-reconciler",
    )
    # 6. start the gRPC server in a background thread with the gRPC-loop pool
    # Build the RetrieveService and RagEngineGRPCClient factories for the
    # QueryOrchestrator path.
    _retrieve_service_factory = None
    _rag_engine_grpc_client_factory = None
    _inference_service_client_factory = None
    try:
        from app.rag_engine.client import RagEngineGRPCClient
        from app.inference_service.client import InferenceServiceGRPCClient
        from app.services.retrieve_service import RetrieveService
        from app.vector_store import get_default_vector_store

        # NOTE (loop isolation): the Query path MUST NOT reuse the parse
        # consumer's _rag_engine_grpc client. The parse consumer runs on the
        # uvicorn loop, so its lazily-created gRPC channel binds to the
        # uvicorn event loop. Query RPCs run on the dedicated gRPC loop
        # (_grpc_loop); reusing that channel from the gRPC loop raises
        # "Task got Future attached to a different loop" (surfaces as an
        # INTERNAL 500 on every Query after the first parse). Instead, build
        # a dedicated client for the Query path — its channel is created
        # lazily on first use, which happens inside a Query RPC and
        # therefore binds to the gRPC loop.
        _query_rag_engine_grpc = RagEngineGRPCClient(
            addr=settings.rag_engine_grpc_addr
        )
        _rag_engine_grpc_client_factory = lambda: _query_rag_engine_grpc

        def _make_retrieve_service(tenant_id: str):
            return RetrieveService(
                db_pool=_db_pool,
                vector_store=get_default_vector_store(),
                rag_engine_client=_query_rag_engine_grpc,
            )
        _retrieve_service_factory = _make_retrieve_service

        # Same loop-isolation rule as the rag-engine Query client: build a
        # dedicated inference-service client for the Query path. Its channel
        # is created lazily inside a Query RPC, binding it to the gRPC loop.
        _query_inference_service_grpc = InferenceServiceGRPCClient(
            addr=settings.inference_service_grpc_addr,
            tls_name=settings.inference_service_tls_name,
            cert_dir=settings.inference_mtls_cert_dir,
        )
        _inference_service_client_factory = lambda: _query_inference_service_grpc
    except Exception:  # noqa: BLE001 — best-effort, service still starts
        logger.exception("Query orchestrator setup failed")

    _grpc_server = _start_grpc_server(
        _db_pool,
        session_cache=_session_cache,
        retrieve_service_factory=_retrieve_service_factory,
        rag_engine_grpc_client_factory=_rag_engine_grpc_client_factory,
        inference_service_client_factory=_inference_service_client_factory,
    )
    # 启动自检：用配置的 embedding / chat 服务 UUID 各做一次真实解析探活，
    # 失败只告警、不阻塞启动（多租户部署不配这两个变量属正常）。
    _schedule_inference_selfcheck()
    print(f"kb-service gRPC server listening on :{settings.grpc_port}", flush=True)
    yield
    if _parse_consumer is not None:
        try:
            await _parse_consumer.stop()
        except Exception:  # noqa: BLE001 — best-effort cleanup
            pass
    if _rebuild_consumer is not None:
        try:
            await _rebuild_consumer.stop()
        except Exception:  # noqa: BLE001 — best-effort cleanup
            pass
    if _grpc_server is not None:
        _grpc_server.stop(grace=5)
    if _outbox_dispatcher is not None:
        await _outbox_dispatcher.stop()
    if _lifecycle_drain_task is not None:
        _lifecycle_drain_task.cancel()
        try:
            await _lifecycle_drain_task
        except (asyncio.CancelledError, Exception):  # noqa: BLE001
            pass
    # D1 向量自管（issue-056）：best-effort 释放 Milvus channel。client 按操作
    # 时的 running loop 分池（跨 loop 缺陷修复，KB-SPLIT-P1G 真实 Milvus 冒烟
    # 确认）：先在 uvicorn loop 关 parse/rebuild insert 用的 client，再镜像下方
    # _query_rag_engine_grpc 的模式在 gRPC loop 关 Query search 用的 client。
    try:
        from app.vector_store import get_default_vector_store

        _milvus_store = get_default_vector_store()
        await _milvus_store.aclose()
        loop = _grpc_server_module._grpc_loop
        future = asyncio.run_coroutine_threadsafe(_milvus_store.aclose(), loop)
        future.result(timeout=5)
    except Exception:  # noqa: BLE001 — best-effort cleanup
        pass
    if _rag_engine_grpc is not None:
        try:
            await _rag_engine_grpc.aclose()
        except Exception:  # noqa: BLE001 — best-effort cleanup
            pass
    # Close the Query-path client on the gRPC loop (its channel was lazily
    # bound to that loop inside Query RPCs).
    if _query_rag_engine_grpc is not None:
        loop = _grpc_server_module._grpc_loop
        future = asyncio.run_coroutine_threadsafe(
            _query_rag_engine_grpc.aclose(), loop
        )
        try:
            future.result(timeout=5)
        except Exception:  # noqa: BLE001 — best-effort cleanup
            pass
    # Close the parse/rebuild inference-service client (uvicorn loop).
    if _inference_service_grpc is not None:
        try:
            await _inference_service_grpc.aclose()
        except Exception:  # noqa: BLE001 — best-effort cleanup
            pass
    # Close the Query-path inference-service client on the gRPC loop.
    if _query_inference_service_grpc is not None:
        loop = _grpc_server_module._grpc_loop
        future = asyncio.run_coroutine_threadsafe(
            _query_inference_service_grpc.aclose(), loop
        )
        try:
            future.result(timeout=5)
        except Exception:  # noqa: BLE001 — best-effort cleanup
            pass
    if _nats_client is not None:
        try:
            # With max_reconnect_attempts=-1 the client may be mid-reconnect at
            # shutdown; drain() raises ConnectionReconnectingError (and
            # ConnectionClosedError if it is already closed) in that case.
            # Shutdown must not fail on it — just drop the connection.
            await _nats_client.drain()
        except Exception:  # noqa: BLE001 — best-effort cleanup
            pass
    if _session_cache is not None:
        # Close the Valkey connection pool backing the session cache on the
        # gRPC loop (same loop where the Valkey client was created).
        loop = _grpc_server_module._grpc_loop
        future = asyncio.run_coroutine_threadsafe(
            _session_cache._valkey.aclose(), loop
        )
        try:
            future.result(timeout=5)
        except Exception:  # noqa: BLE001 — best-effort cleanup
            pass
    # Close the outbox pool (uvicorn loop)
    if _outbox_pool is not None:
        await _outbox_pool.close()
    # Close the gRPC-loop pool on its own loop
    if _db_pool is not None:
        loop = _grpc_server_module._grpc_loop
        future = asyncio.run_coroutine_threadsafe(_db_pool.close(), loop)
        try:
            future.result(timeout=5)
        except Exception:  # noqa: BLE001 — best-effort cleanup
            pass


app = FastAPI(title="ANI kb-service", version="1.0.0", lifespan=lifespan)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/readyz")
async def readyz(response: Response):
    # US-010: readiness reflects DB pools + outbox dispatcher + cache availability.
    # session_cache is best-effort (Query degrades to DB-only), so it does not
    # gate readiness — reported for observability but not required for "ok".
    # parse_consumer is also reported for observability (KB-SPLIT-P4A, always
    # on); it does not gate readiness — a parse consumer that failed to start
    # is best-effort and the process still serves queries.
    #
    # KB-SPLIT-P3C (issue-063, ADR §五-阶段3 / §一-1.3): gating semantics are
    # exactly db pool + outbox dispatcher + gRPC server. NATS / rag-engine /
    # Milvus / RustFS are reported as dependency health but MUST NOT gate:
    # their unavailability is designed degradation (NATS down → outbox backlog)
    # or fast-fail (RustFS HeadObject → UNAVAILABLE), neither of which makes the
    # process unhealthy.
    ready = {
        "db": _db_pool is not None and not _db_pool._closed,
        "outbox_db": _outbox_pool is not None and not _outbox_pool._closed,
        "outbox_dispatcher": _outbox_dispatcher is not None,
        "session_cache": _session_cache is not None,
        "grpc": _grpc_server is not None,
        "parse_consumer": _parse_consumer is not None,
        "rebuild_consumer": _rebuild_consumer is not None,
    }
    # Dependency health (reported only, never gating — ADR §五-阶段3).
    dependencies = await _probe_dependencies()
    # Gating: only db + outbox dispatcher + gRPC server gate the "ok" status.
    ok = ready["db"] and ready["outbox_dispatcher"] and ready["grpc"]
    response.status_code = 200 if ok else 503
    return {
        "status": "ok" if ok else "degraded",
        "components": ready,
        "dependencies": dependencies,
    }


async def _probe_dependencies() -> dict[str, Any]:
    """Best-effort dependency reachability (report-only, never gating).

    Each dependency is probed independently with a short timeout and never
    raises: an unreachable dependency yields ``{"healthy": False, ...}``
    without affecting the ``/readyz`` status. TCP-level probes are used
    deliberately (not the loop-bound async clients) so the probe is safe on
    the uvicorn loop regardless of which event loop owns the real client —
    a probe for the gRPC loop's rag-engine client would otherwise cross loops.
    """
    nats = {
        "healthy": _nats_client is not None and _nats_client.is_connected,
        "detail": "connected" if _nats_client is not None else "not configured",
    }
    # Valkey is reported as a TCP-reachable dependency so a Valkey outage is
    # visible on /readyz even though _session_cache is a construction-time
    # object (valkey.asyncio.from_url does not connect) and therefore does not
    # reflect liveliness. Report-only: Valkey down is in-design degradation
    # (Query falls back to DB-only, ADR §一-1.3), never gating.
    parsed_valkey = urllib.parse.urlsplit(settings.valkey_url)
    valkey_addr = f"{parsed_valkey.hostname or ''}:{parsed_valkey.port or 6379}"
    valkey, rag_engine, milvus, rustfs, inference_service = await asyncio.gather(
        _probe_tcp(valkey_addr),
        _probe_tcp(settings.rag_engine_grpc_addr),
        _probe_tcp(settings.milvus_addr),
        _probe_tcp(settings.rustfs_endpoint),
        _probe_tcp(settings.inference_service_grpc_addr),
    )
    return {
        "nats": nats,
        "valkey": valkey,
        "rag_engine": rag_engine,
        "milvus": milvus,
        "rustfs": rustfs,
        "inference_service": inference_service,
    }


def _schedule_inference_selfcheck() -> None:
    """Fire-and-forget startup probe of the configured inference service UUIDs.

    用 ``KB_EMBEDDING_SERVICE_ID`` / ``KB_CHAT_SERVICE_ID`` 各做一次真实解析
    探活（经 metadata 带自检租户）。失败仅告警，不阻塞启动；未配置 id 或
    未配置自检租户时跳过并记录 info（多租户部署的正常状态）。
    自检跑在 gRPC loop 上，避免与 Query 路径的客户端跨 loop。
    """
    service_ids = [
        ("embedding", settings.kb_embedding_service_id),
        ("chat", settings.kb_chat_service_id),
    ]
    service_ids = [(role, sid) for role, sid in service_ids if (sid or "").strip()]
    if not service_ids:
        logger.info(
            "inference self-check skipped: KB_EMBEDDING_SERVICE_ID / "
            "KB_CHAT_SERVICE_ID not configured"
        )
        return
    tenant_id = (settings.kb_inference_selfcheck_tenant_id or "").strip()
    if not tenant_id:
        logger.info(
            "inference self-check skipped: KB_INFERENCE_SELFCHECK_TENANT_ID "
            "not configured (service ids present)"
        )
        return

    async def _run() -> None:
        for role, service_id in service_ids:
            client = None
            try:
                from app.inference_service.client import (
                    InferenceServiceGRPCClient,
                )

                client = InferenceServiceGRPCClient(
                    addr=settings.inference_service_grpc_addr,
                    tls_name=settings.inference_service_tls_name,
                    cert_dir=settings.inference_mtls_cert_dir,
                )
                resolved = await client.resolve_endpoint(
                    inference_service_id=service_id, tenant_id=tenant_id
                )
                logger.info(
                    "inference self-check ok (%s): service=%s model=%s "
                    "version=%s base_url=%s",
                    role,
                    service_id,
                    resolved.served_model_name,
                    resolved.model_version_id,
                    resolved.base_url,
                )
            except Exception as exc:  # noqa: BLE001 — 自检失败仅告警
                logger.warning(
                    "inference self-check failed (%s, service=%s, tenant=%s): %s",
                    role, service_id, tenant_id, exc,
                )
            finally:
                if client is not None:
                    try:
                        await client.aclose()
                    except Exception:  # noqa: BLE001
                        pass

    try:
        loop = _grpc_server_module._grpc_loop
        asyncio.run_coroutine_threadsafe(_run(), loop)
    except Exception:  # noqa: BLE001 — 自检永不阻塞启动
        logger.warning("inference self-check could not be scheduled", exc_info=True)


async def _probe_tcp(addr: str, timeout: float = 0.3) -> dict[str, Any]:
    """TCP connect probe for a ``host:port`` endpoint; never raises.

    P1-1: the default timeout is deliberately kept well under the K8s
    readinessProbe ``timeoutSeconds`` (default 1s). These are *report-only*
    dependencies and MUST NOT gate readiness (ADR §五-阶段3); if the probe
    budget matched the probe timeout, an unreachable dependency would let the
    probe hang past the deadline and mark the Pod not-ready — silently turning
    a reported dependency into a gate. All three probes run via ``gather``, so
    worst-case wall time is one ``timeout``.

    P3-6: bracketed IPv6 (``[::1]:8000``) is unwrapped before connecting;
    ``open_connection`` expects the bare address, not the URL literal form.
    """
    host, _, port_str = addr.rpartition(":")
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    if not host or not port_str.isdigit():
        return {"healthy": False, "detail": f"unparseable addr {addr!r}"}
    try:
        _, writer = await asyncio.wait_for(
            asyncio.open_connection(host, int(port_str)), timeout=timeout
        )
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:  # noqa: BLE001 — best-effort close
            pass
        return {"healthy": True, "detail": "reachable"}
    except Exception as e:  # noqa: BLE001 — dependency probe is best-effort
        return {"healthy": False, "detail": f"unreachable: {e}"}


@app.get("/metrics")
async def metrics_endpoint():
    """Prometheus scrape endpoint (KB-SPLIT-P3C, ADR §五-阶段4).

    Serialises kb's private metric registry in Prometheus text exposition
    format so #066 can scrape real domain data during full-path acceptance.
    """
    from starlette.responses import Response

    return Response(
        content=metrics.render_metrics(),
        media_type="text/plain; version=0.0.4; charset=utf-8",
    )


def _configure_logging() -> None:
    """Configure root logging so ``app.*`` loggers actually emit to stdout.

    kb-service previously had **no** logging configuration: the root logger
    kept the stdlib default (level=WARNING, no handlers), so every
    ``logger.info`` / ``logger.warning`` / ``logger.exception`` in
    ``app.consumers.*`` / ``app.services.*`` was silently dropped and
    ``kubectl logs`` showed only uvicorn's own lines. That made a stalled
    parse pipeline impossible to diagnose from logs (no early-return branch
    or swallowed exception was visible).

    uvicorn's default ``log_config`` configures only the ``uvicorn*`` loggers
    and sets ``disable_existing_loggers=False``, so configuring the root
    logger here is sufficient for the whole app to log. ``LOG_LEVEL``
    (default INFO) lets a deployment quiet or verbose it without a rebuild.
    """
    level_name = os.environ.get("LOG_LEVEL", "INFO").upper()
    level = getattr(logging, level_name, logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stdout,
        force=True,
    )


def main():
    # Configure logging before anything else so startup failures are visible.
    _configure_logging()
    # uvicorn owns the event loop and runs the lifespan (startup + shutdown).
    # The gRPC server is started inside the lifespan on a background thread.
    uvicorn.run(app, host="0.0.0.0", port=8002, log_level="info")


if __name__ == "__main__":
    main()
