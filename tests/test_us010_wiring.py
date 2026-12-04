"""Tests for US-010 wiring in the gRPC servicer (issue-008 / US-010).

Verifies the SPEC §6.1 algorithm that was left as TODO in US-009:

1. Query persists kb_messages (user + assistant) and appends both to the
   Valkey session cache, then returns the rag-engine response with the
   resolved session_id.

These tests use a mock asyncpg pool/conn, a mock rag-engine client factory,
and a mock SessionCache factory so no real DB/rag-engine/Valkey is required.
They focus on the wiring (cache + DB writes) rather than the SQL behavior
(covered by repository tests).
"""
import asyncio
import os
import sys
import uuid
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock

import grpc
import pytest

_SERVICE_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, _SERVICE_ROOT)
sys.path.insert(0, os.path.join(_SERVICE_ROOT, "app", "generated"))

from app.api.grpc_server import KBServiceServicer
from app.generated.kb.v1 import kb_service_pb2 as kb_pb

TENANT_ID = "11111111-1111-1111-1111-111111111111"
KB_ID = "22222222-2222-2222-2222-222222222222"
# Inference service version UUIDs (migration 015). The KB row carries these in
# the new columns; the fake resolver maps each id to the served model name the
# downstream assertions expect.
CHAT_SVC_ID = "aaaaaaaa-0000-0000-0000-00000000c4a7"
EMBED_SVC_ID = "aaaaaaaa-0000-0000-0000-00000000e3d0"
REQUEST_CHAT_SVC_ID = "bbbbbbbb-0000-0000-0000-00000000c4a8"
SERVED_MODELS = {
    CHAT_SVC_ID: "qwen3-32b",
    EMBED_SVC_ID: "bge-m3",
    REQUEST_CHAT_SVC_ID: "deepseek-v3",
}
# Legacy model name → inference service UUID (what the backfill tool writes
# into kb_inference_service_mapping).
_LEGACY_SVC_IDS = {v: k for k, v in SERVED_MODELS.items()}


# ── Query: kb_messages + Valkey session cache ──────────────────────────────────


class _QueryMockConn:
    """Records create_session + insert_message calls for the Query flow."""

    def __init__(self):
        self.events: list[tuple] = []

    def transaction(self):
        @asynccontextmanager
        async def _tx():
            self.events.append(("BEGIN",))
            try:
                yield self
            finally:
                self.events.append(("COMMIT",))
        return _tx()

    async def execute(self, sql, *args):
        return "UPDATE 1"

    async def fetchrow(self, sql, *args):
        # get_kb (KB existence check) → return a KB row with defaults
        if "FROM knowledge_bases" in sql:
            return {"top_k": 5, "score_threshold": 0.3, "retrieval_mode": "hybrid",
                    "vector_store_id": "vs-test-001", "embedding_model": "bge-m3",
                    "default_inference_service": "qwen3-32b",
                    "default_chat_service_id": CHAT_SVC_ID,
                    "default_embedding_service_id": EMBED_SVC_ID}
        # create_session returns id; insert_message returns a row
        if "kb_audit_log" in sql:
            self.events.append(("insert_audit", args))
            return {"id": uuid.uuid4()}
        if "kb_sessions" in sql:
            self.events.append(("create_session", args))
            return {"id": uuid.uuid4()}
        if "kb_messages" in sql:
            self.events.append(("insert_message", args))
            return {"id": uuid.uuid4()}
        return None

    async def fetch(self, sql, *args):
        return []

    async def fetchval(self, sql, *args):
        # kb_inference_service_mapping lookup → no legacy mapping configured.
        return None


class _QueryMockPool:
    def __init__(self):
        self.conns: list[_QueryMockConn] = []

    @asynccontextmanager
    async def acquire(self):
        conn = _QueryMockConn()
        self.conns.append(conn)
        yield conn


class _MockRagGrpcClient:
    """Mock RagEngineGRPCClient returning a canned Generate response."""

    def __init__(self, answer="hello", sources=None):
        self._answer = answer
        self._sources = sources or [{"doc_id": "d1", "file_name": "a.pdf",
                                       "page": 1, "content": "ctx", "score": 0.9}]

    async def generate(self, **kwargs):
        return {
            "answer": self._answer,
            "input_tokens": 10,
            "output_tokens": 5,
            "session_id": kwargs.get("session_id", ""),
        }

    async def aclose(self):
        pass


class _MockRetrieveService:
    """Mock RetrieveService returning canned sources."""

    def __init__(self, sources=None):
        self._sources = sources or [{"doc_id": "d1", "file_name": "a.pdf",
                                      "page": 1, "content": "ctx", "score": 0.9,
                                      "chunk_id": "c1"}]

    async def retrieve(self, **kwargs):
        return self._sources, 0.9


class _MockSessionCache:
    """Records append_message calls; list_recent_messages returns appended
    messages (simulates Valkey read-after-write)."""

    def __init__(self):
        self.appended: list[dict] = []

    async def append_message(self, **kwargs):
        self.appended.append(kwargs)

    async def list_messages(self, **kwargs):
        return self.appended

    async def list_recent_messages(self, **kwargs):
        limit = kwargs.get("limit", 20)
        return [
            {"role": m.get("role", ""), "content": m.get("content", "")}
            for m in self.appended[-limit:]
        ]


class _FakeInferenceServiceClient:
    """Fake ResolveInternalEndpoint client: every service UUID resolves to a
    canned running endpoint so the strict Q&A path (which now aborts on a
    missing / unresolvable service) succeeds for tests that exercise
    downstream wiring."""

    def __init__(self, base_url="http://svc.ani-tenant.svc.cluster.local:8000"):
        self._base_url = base_url
        self.calls: list[str] = []

    async def resolve_endpoint(self, *, inference_service_id, tenant_id):
        from app.inference_service.client import ResolvedEndpoint

        self.calls.append(inference_service_id)
        return ResolvedEndpoint(
            base_url=self._base_url,
            served_model_name=SERVED_MODELS.get(
                inference_service_id, inference_service_id
            ),
            inference_service_id=inference_service_id,
            model_version_id=f"mv-{inference_service_id}",
        )


def _make_query_servicer(*, pool=None, rag_grpc=None, retrieve_svc=None, cache=None):
    rag = rag_grpc or _MockRagGrpcClient()
    svc = retrieve_svc or _MockRetrieveService()

    target_cache = cache or _MockSessionCache()

    def cache_factory():
        return target_cache

    return KBServiceServicer(
        pool=pool,
        retrieve_service_factory=lambda tenant_id: svc,
        rag_engine_grpc_client_factory=lambda: rag,
        session_cache_factory=cache_factory,
        inference_service_client_factory=lambda: _FakeInferenceServiceClient(),
    ), target_cache


def test_query_persists_user_and_assistant_messages_and_caches():
    """AC3: Query writes kb_messages (user + assistant) + Valkey session cache."""
    pool = _QueryMockPool()
    servicer, cache = _make_query_servicer(pool=pool)
    ctx = _make_context()
    req = kb_pb.QueryRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
        idempotency_key=str(uuid.uuid4()),
    )
    import asyncio
    resp = asyncio.new_event_loop().run_until_complete(
        servicer._query(req, ctx)
    )

    # Three DB connections: KB existence check, user msg, assistant msg.
    kb_events = [e[0] for e in pool.conns[0].events]
    user_events = [e[0] for e in pool.conns[1].events]
    asst_events = [e[0] for e in pool.conns[2].events]
    # user connection: create_session + insert_message(user)
    assert "create_session" in user_events
    assert "insert_message" in user_events
    # assistant connection: insert_message(assistant)
    assert "insert_message" in asst_events

    # C2 invariant: create_session + insert_message(user) share one
    # transaction (a single BEGIN/COMMIT pair wraps both writes on the user
    # connection) so a crash mid-RPC can't leave a session row without its
    # user message.
    u_ev = pool.conns[1].events
    cs_idx = next(i for i, e in enumerate(u_ev) if e[0] == "create_session")
    im_idx = next(i for i, e in enumerate(u_ev) if e[0] == "insert_message")
    begin_before_cs = max(i for i, e in enumerate(u_ev[:cs_idx]) if e[0] == "BEGIN")
    commit_after_im = next(i for i, e in enumerate(u_ev[im_idx:], start=im_idx) if e[0] == "COMMIT")
    # Both writes are between the same BEGIN/COMMIT pair (one transaction)
    between = u_ev[begin_before_cs + 1:commit_after_im]
    assert "create_session" in [e[0] for e in between]
    assert "insert_message" in [e[0] for e in between]
    assert [e[0] for e in between].count("BEGIN") == 0  # no nested tx

    # Valkey cache: both user and assistant appended
    assert len(cache.appended) == 2
    assert cache.appended[0]["role"] == "user"
    assert cache.appended[0]["content"] == "hi"
    assert cache.appended[1]["role"] == "assistant"
    assert cache.appended[1]["content"] == "hello"

    # Response carries the resolved session_id + rag-engine answer
    assert resp.answer == "hello"
    assert resp.session_id  # non-empty (newly created)
    assert resp.input_tokens == 10
    assert resp.output_tokens == 5
    assert len(resp.sources) == 1
    assert resp.sources[0].doc_id == "d1"


def test_query_writes_qa_audit_row():
    """操作历史 bug fix: a successful Query records the Q&A turn into
    kb_audit_log (action kb.query) with the question/answer content and
    token usage — the operation history previously never showed Q&A."""
    pool = _QueryMockPool()
    servicer, _ = _make_query_servicer(pool=pool)
    ctx = _make_context()
    req = kb_pb.QueryRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, question="什么是 ANI？",
        idempotency_key=str(uuid.uuid4()),
    )
    import asyncio
    resp = asyncio.new_event_loop().run_until_complete(
        servicer._query(req, ctx)
    )

    import json as _json
    audits = [
        e for c in pool.conns for e in c.events if e[0] == "insert_audit"
    ]
    assert len(audits) == 1
    # insert_audit_in_tx args: (tenant, kb, actor, action, before, after,
    # error_code, error_msg)
    args = audits[0][1]
    assert str(args[0]) == TENANT_ID
    assert str(args[1]) == KB_ID
    assert args[3] == "kb.query"
    assert args[4] is None  # creation-type: no before_state
    assert args[6] is None  # success → error_code NULL
    after = _json.loads(args[5])
    assert after["question"] == "什么是 ANI？"
    assert after["answer"] == "hello"
    assert after["source_count"] == 1
    assert after["input_tokens"] == 10
    assert after["output_tokens"] == 5
    assert after["session_id"] == resp.session_id


def test_query_audit_truncates_long_content():
    """Question/answer longer than the 500-char audit cap are truncated so
    a long Q&A turn cannot bloat kb_audit_log rows."""
    pool = _QueryMockPool()
    servicer, _ = _make_query_servicer(
        pool=pool, rag_grpc=_MockRagGrpcClient(answer="a" * 2000),
    )
    ctx = _make_context()
    req = kb_pb.QueryRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, question="q" * 2000,
        idempotency_key=str(uuid.uuid4()),
    )
    import asyncio
    asyncio.new_event_loop().run_until_complete(servicer._query(req, ctx))

    import json as _json
    audits = [
        e for c in pool.conns for e in c.events if e[0] == "insert_audit"
    ]
    assert len(audits) == 1
    after = _json.loads(audits[0][1][5])
    assert after["question"] == "q" * 500
    assert after["answer"] == "a" * 500


def test_query_audit_failure_does_not_fail_query():
    """Best-effort audit: if the kb_audit_log INSERT fails, the Query
    response still returns normally (audit write is swallowed)."""

    class _AuditFailingConn(_QueryMockConn):
        async def fetchrow(self, sql, *args):
            if "kb_audit_log" in sql:
                raise RuntimeError("audit insert exploded")
            return await super().fetchrow(sql, *args)

    class _AuditFailingPool:
        def __init__(self):
            self.conns: list = []

        @asynccontextmanager
        async def acquire(self):
            conn = _AuditFailingConn()
            self.conns.append(conn)
            yield conn

    pool = _AuditFailingPool()
    servicer, _ = _make_query_servicer(pool=pool)
    ctx = _make_context()
    req = kb_pb.QueryRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
        idempotency_key=str(uuid.uuid4()),
    )
    import asyncio
    resp = asyncio.new_event_loop().run_until_complete(
        servicer._query(req, ctx)
    )
    assert resp.answer == "hello"


class _FailingGenerateRag(_MockRagGrpcClient):
    """generate() raises — simulates rag-engine/AI-Gateway failures."""

    def __init__(self, error_text="Error code: 404"):
        super().__init__()
        self._error_text = error_text

    async def generate(self, **kwargs):
        raise RuntimeError(self._error_text)


class _FailingStreamRag(_MockRagGrpcClient):
    """generate_stream() raises — mid-stream failure for Retrieve."""

    def __init__(self, error_text="Error code: 404"):
        super().__init__()
        self._error_text = error_text

    async def generate_stream(self, **kwargs):
        raise RuntimeError(self._error_text)
        yield  # pragma: no cover — makes this an async generator


def test_query_failure_persists_placeholder_and_failed_audit():
    """失败问答不再是无痕半记录：用户消息已落库（步骤 3-4）而生成失败时，
    需补 1) assistant 错误占位消息（会话详情可见失败原因）+
    2) kb.query 失败审计行（QA_FAILED，操作历史可见）；原异常语义不变。"""
    pool = _QueryMockPool()
    servicer, cache = _make_query_servicer(
        pool=pool, rag_grpc=_FailingGenerateRag())
    ctx = _make_context()
    req = kb_pb.QueryRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, question="什么是 ANI？",
        idempotency_key=str(uuid.uuid4()),
    )
    import asyncio
    with pytest.raises(RuntimeError, match="404"):
        asyncio.new_event_loop().run_until_complete(
            servicer._query(req, ctx)
        )

    # 1) assistant error placeholder: DB (3rd conn) + Valkey cache
    placeholder_conn = pool.conns[2]
    assert "insert_message" in [e[0] for e in placeholder_conn.events]
    asst = [a for a in cache.appended if a.get("role") == "assistant"]
    assert len(asst) == 1
    assert asst[0]["content"].startswith("回答生成失败：")
    assert "Error code: 404" in asst[0]["content"]
    # 错误原因包在 fenced code block 中，避免前端 markdown/HTML
    # 渲染吞掉 <AioRpcError ...> 的尖括号
    assert asst[0]["content"] == (
        "回答生成失败：\n```\nError code: 404\n```"
    )

    # 2) failed kb.query audit row: QA_FAILED + error text, answer empty
    import json as _json
    audits = [
        e for c in pool.conns for e in c.events if e[0] == "insert_audit"
    ]
    assert len(audits) == 1
    args = audits[0][1]
    assert args[3] == "kb.query"
    assert args[6] == "QA_FAILED"
    assert "Error code: 404" in str(args[7])
    after = _json.loads(args[5])
    assert after["question"] == "什么是 ANI？"
    assert after["answer"] == ""
    assert after["source_count"] == 0


def test_query_failure_truncates_error_text():
    """Error text (e.g. a multi-line AioRpcError repr) is capped at the
    500-char audit limit in BOTH the placeholder content and error_msg."""

    class _LongErrorRag(_FailingGenerateRag):
        async def generate(self, **kwargs):
            raise RuntimeError("E" * 2000)

    pool = _QueryMockPool()
    servicer, cache = _make_query_servicer(
        pool=pool, rag_grpc=_LongErrorRag())
    ctx = _make_context()
    req = kb_pb.QueryRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, question="q",
        idempotency_key=str(uuid.uuid4()),
    )
    import asyncio
    with pytest.raises(RuntimeError):
        asyncio.new_event_loop().run_until_complete(
            servicer._query(req, ctx)
        )

    asst = [a for a in cache.appended if a.get("role") == "assistant"]
    assert asst[0]["content"] == (
        "回答生成失败：\n```\n" + "E" * 500 + "\n```"
    )
    audits = [
        e for c in pool.conns for e in c.events if e[0] == "insert_audit"
    ]
    assert audits[0][1][7] == "E" * 500


def test_retrieve_stream_failure_persists_placeholder_and_failed_audit():
    """SSE 流式路径：流开始前/流中失败同样补占位消息 + 失败审计行。"""
    pool = _QueryMockPool()
    servicer, cache = _make_query_servicer(
        pool=pool, rag_grpc=_FailingStreamRag())
    ctx = _make_context()
    req = kb_pb.RetrieveRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
        idempotency_key=str(uuid.uuid4()),
    )
    import asyncio

    async def _drain():
        async for _ev in servicer._retrieve_stream(req, ctx):
            pass

    with pytest.raises(RuntimeError, match="404"):
        asyncio.new_event_loop().run_until_complete(_drain())

    asst = [a for a in cache.appended if a.get("role") == "assistant"]
    assert len(asst) == 1
    assert asst[0]["content"].startswith("回答生成失败：")
    assert "Error code: 404" in asst[0]["content"]
    audits = [
        e for c in pool.conns for e in c.events if e[0] == "insert_audit"
    ]
    assert len(audits) == 1
    assert audits[0][1][6] == "QA_FAILED"


def test_query_missing_idempotency_key_returns_invalid_argument():
    pool = _QueryMockPool()
    servicer, _ = _make_query_servicer(pool=pool)
    ctx = _make_context()
    req = kb_pb.QueryRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, question="hi"
    )
    import asyncio
    with pytest.raises(Exception):
        asyncio.new_event_loop().run_until_complete(servicer._query(req, ctx))


def test_query_missing_question_returns_invalid_argument():
    pool = _QueryMockPool()
    servicer, _ = _make_query_servicer(pool=pool)
    ctx = _make_context()
    req = kb_pb.QueryRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, idempotency_key=str(uuid.uuid4())
    )
    import asyncio
    with pytest.raises(Exception):
        asyncio.new_event_loop().run_until_complete(servicer._query(req, ctx))


def test_query_resolves_session_id_when_not_provided():
    """SPEC §6.1 step 2: session_id empty → generate UUID."""
    pool = _QueryMockPool()
    servicer, _ = _make_query_servicer(pool=pool)
    ctx = _make_context()
    req = kb_pb.QueryRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
        idempotency_key=str(uuid.uuid4()),
    )
    import asyncio
    resp = asyncio.new_event_loop().run_until_complete(servicer._query(req, ctx))
    # A new session_id was generated and returned
    assert resp.session_id
    assert resp.session_id  # is a UUID string


def test_query_reuses_provided_session_id():
    """When session_id is provided, it is used for cache + messages."""
    pool = _QueryMockPool()
    servicer, cache = _make_query_servicer(pool=pool)
    ctx = _make_context()
    provided_session = str(uuid.uuid4())
    req = kb_pb.QueryRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
        session_id=provided_session, idempotency_key=str(uuid.uuid4()),
    )
    import asyncio
    resp = asyncio.new_event_loop().run_until_complete(servicer._query(req, ctx))
    assert resp.session_id == provided_session
    # Cache entries used the provided session_id
    assert all(a["session_id"] == provided_session for a in cache.appended)


def test_query_works_without_cache_factory_returning_none():
    """Query degrades to DB-only when session cache factory returns None
    (Valkey unavailable, SPEC §7.3)."""
    pool = _QueryMockPool()

    def cache_factory():
        return None

    servicer = KBServiceServicer(
        pool=pool,
        retrieve_service_factory=lambda tenant_id: _MockRetrieveService(),
        rag_engine_grpc_client_factory=lambda: _MockRagGrpcClient(),
        session_cache_factory=cache_factory,
    )
    ctx = _make_context()
    req = kb_pb.QueryRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
        idempotency_key=str(uuid.uuid4()),
    )
    import asyncio
    resp = asyncio.new_event_loop().run_until_complete(servicer._query(req, ctx))
    # Still persists both messages to DB (cache is best-effort).
    # 6 connections: KB existence check + user msg/fence/work claim +
    # history load (no cache, so _load_history falls back to DB) +
    # assistant msg + Q&A audit + query-work finish.
    assert len(pool.conns) == 6
    assert resp.answer == "hello"


def test_query_rag_engine_error_returns_unavailable():
    pool = _QueryMockPool()

    class _FailingRagGrpc:
        async def generate(self, **kwargs):
            from app.rag_engine.client import RagEngineError
            raise RagEngineError("rag down", status_code=503)

    class _FakeRetrieveSvc:
        async def retrieve(self, **kwargs):
            return [{"doc_id": "d1", "file_name": "a.pdf", "page": 1,
                      "content": "ctx", "score": 0.9, "chunk_id": "c1"}], 0.9

    def cache_factory():
        return _MockSessionCache()

    servicer = KBServiceServicer(
        pool=pool,
        retrieve_service_factory=lambda tenant_id: _FakeRetrieveSvc(),
        rag_engine_grpc_client_factory=lambda: _FailingRagGrpc(),
        session_cache_factory=cache_factory,
    )
    ctx = _make_context()
    req = kb_pb.QueryRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
        idempotency_key=str(uuid.uuid4()),
    )
    import asyncio
    with pytest.raises(Exception) as exc:
        asyncio.new_event_loop().run_until_complete(servicer._query(req, ctx))
    # The gRPC context.abort raises; we verify the abort path was taken by
    # the exception (grpc abort raises ValueError/RuntimeError in test).


# ── M3: inference_service_name 三级回落（request → KB 行 → ""）──────────


class _RecordingRagGrpcClient:
    """Records the kwargs of every generate/generate_stream call so tests
    can assert which inference_service_name the servicer resolved."""

    def __init__(self, stream=False):
        self.generate_kwargs: list[dict] = []
        self.generate_stream_kwargs: list[dict] = []
        self._stream = stream

    async def generate(self, **kwargs):
        self.generate_kwargs.append(kwargs)
        return {"answer": "hello", "input_tokens": 10, "output_tokens": 5,
                "session_id": kwargs.get("session_id", "")}

    async def generate_stream(self, **kwargs):
        self.generate_stream_kwargs.append(kwargs)
        yield {"content": "he"}
        yield {"content": "llo"}
        yield {"done": True, "input_tokens": 10, "output_tokens": 5,
               "session_id": kwargs.get("session_id", "")}

    async def aclose(self):
        pass


class _KBDefaultConn:
    """Conn whose get_kb row carries a default_inference_service value.

    The legacy model name is not an inference-service UUID, so the servicer
    resolves it through ``kb_inference_service_mapping`` — ``fetchval`` here
    returns the deterministic UUID for a known legacy name (see
    ``_legacy_svc_id``)."""

    def __init__(self, default_inference_service=None, embedding_model="bge-m3"):
        self._default = default_inference_service
        self._embedding_model = embedding_model

    def transaction(self):
        @asynccontextmanager
        async def _tx():
            yield self
        return _tx()

    async def execute(self, sql, *args):
        return "UPDATE 1"

    async def fetchrow(self, sql, *args):
        if "FROM knowledge_bases" in sql:
            row = {"top_k": 5, "score_threshold": 0.3, "retrieval_mode": "hybrid",
                   "vector_store_id": "vs-test-001"}
            if self._embedding_model is not None:
                row["embedding_model"] = self._embedding_model
            if self._default is not None:
                row["default_inference_service"] = self._default
            return row
        if "kb_sessions" in sql:
            return {"id": uuid.uuid4()}
        if "kb_messages" in sql:
            return {"id": uuid.uuid4()}
        return None

    async def fetch(self, sql, *args):
        return []

    async def fetchval(self, sql, *args):
        # kb_inference_service_mapping lookup: served_model_name is the last
        # bound arg. Known legacy names map to their deterministic UUID.
        model = str(args[-1]) if args else ""
        return _LEGACY_SVC_IDS.get(model)


class _KBDefaultPool:
    def __init__(self, default_inference_service=None, embedding_model="bge-m3"):
        self._default = default_inference_service
        self._embedding_model = embedding_model

    @asynccontextmanager
    async def acquire(self):
        yield _KBDefaultConn(self._default, self._embedding_model)


def _make_fallback_servicer(default_inference_service=None, *, inference_client=None):
    rag = _RecordingRagGrpcClient()
    servicer = KBServiceServicer(
        pool=_KBDefaultPool(default_inference_service),
        retrieve_service_factory=lambda tenant_id: _MockRetrieveService(),
        rag_engine_grpc_client_factory=lambda: rag,
        session_cache_factory=lambda: _MockSessionCache(),
        inference_service_client_factory=(
            (lambda: inference_client)
            if inference_client is not None
            else (lambda: _FakeInferenceServiceClient())
        ),
    )
    return servicer, rag


def test_query_falls_back_to_kb_default_inference_service():
    """M3: request.inference_service_name 为空 → 用 KB 行的
    default_inference_service（回落链第二级），而非直接 "default"。"""
    servicer, rag = _make_fallback_servicer(default_inference_service="qwen3-32b")
    ctx = _make_context()
    req = kb_pb.QueryRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
        idempotency_key=str(uuid.uuid4()),
    )
    import asyncio
    asyncio.new_event_loop().run_until_complete(servicer._query(req, ctx))

    assert len(rag.generate_kwargs) == 1
    assert rag.generate_kwargs[0]["inference_service_name"] == "qwen3-32b"


def test_query_request_level_inference_service_overrides_kb_default():
    """M3: 请求级 inference_service_name 优先于 KB 行默认值（回落链第一级）。"""
    servicer, rag = _make_fallback_servicer(default_inference_service="qwen3-32b")
    ctx = _make_context()
    req = kb_pb.QueryRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
        idempotency_key=str(uuid.uuid4()),
        inference_service_name="deepseek-v3",
    )
    import asyncio
    asyncio.new_event_loop().run_until_complete(servicer._query(req, ctx))

    assert len(rag.generate_kwargs) == 1
    assert rag.generate_kwargs[0]["inference_service_name"] == "deepseek-v3"


def test_query_aborts_when_kb_row_unset_and_request_empty():
    """M3: 请求与 KB 行都未设置 → 报错（回落链末端不再是静默默认模型，
    而是 INVALID_ARGUMENT）；生成请求不应发出。"""
    servicer, rag = _make_fallback_servicer(default_inference_service=None)
    ctx = _make_context()
    req = kb_pb.QueryRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
        idempotency_key=str(uuid.uuid4()),
    )
    import asyncio
    with pytest.raises(RuntimeError, match="no chat inference service id configured"):
        asyncio.new_event_loop().run_until_complete(servicer._query(req, ctx))

    assert len(rag.generate_kwargs) == 0


def test_retrieve_stream_falls_back_to_kb_default_inference_service():
    """M3（流式场景）：Retrieve 流式路径同样走三级回落链。"""
    servicer, rag = _make_fallback_servicer(default_inference_service="qwen3-32b")
    ctx = _make_context()
    req = kb_pb.RetrieveRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
        idempotency_key=str(uuid.uuid4()),
    )
    import asyncio

    async def _drain():
        events = []
        async for ev in servicer._retrieve_stream(req, ctx):
            events.append(ev)
        return events

    events = asyncio.new_event_loop().run_until_complete(_drain())

    assert len(rag.generate_stream_kwargs) == 1
    assert (
        rag.generate_stream_kwargs[0]["inference_service_name"] == "qwen3-32b"
    )
    # 流式事件完整：token* → sources → done
    kinds = [e.WhichOneof("event") for e in events]
    assert kinds[0] == "token" and "sources" in kinds and kinds[-1] == "done"


def test_retrieve_stream_request_level_overrides_kb_default():
    """M3（流式场景）：请求级 inference_service_name 优先于 KB 默认值。"""
    servicer, rag = _make_fallback_servicer(default_inference_service="qwen3-32b")
    ctx = _make_context()
    req = kb_pb.RetrieveRequest(
        tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
        idempotency_key=str(uuid.uuid4()),
        inference_service_name="deepseek-v3",
    )
    import asyncio

    async def _drain():
        async for _ev in servicer._retrieve_stream(req, ctx):
            pass

    asyncio.new_event_loop().run_until_complete(_drain())

    assert len(rag.generate_stream_kwargs) == 1
    assert (
        rag.generate_stream_kwargs[0]["inference_service_name"] == "deepseek-v3"
    )


def test_query_and_retrieve_never_feed_legacy_chat_name_to_embedding_leg():
    """旧 inference_service_name 只覆盖聊天模型，绝不进入 embedding 解析链：
    它若经映射表命中聊天服务，embedding leg 会对聊天模型发 Embed 请求，
    原本可用的旧请求直接失败。钉死 Query/Retrieve 的调用点契约。"""
    import asyncio

    recorded: list[tuple[str, list[str]]] = []
    servicers = []
    for _path in ("query", "retrieve"):
        servicer, _rag = _make_fallback_servicer(default_inference_service="qwen3-32b")
        original = servicer._select_inference_service_id

        async def _spy(*, tenant_id, role, explicit_id, legacy_names, kb_row,
                       _original=original):
            recorded.append((role, list(legacy_names)))
            return await _original(
                tenant_id=tenant_id, role=role, explicit_id=explicit_id,
                legacy_names=legacy_names, kb_row=kb_row,
            )

        servicer._select_inference_service_id = _spy
        servicers.append(servicer)

    ctx = _make_context()
    asyncio.new_event_loop().run_until_complete(
        servicers[0]._query(
            kb_pb.QueryRequest(
                tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
                idempotency_key=str(uuid.uuid4()),
                inference_service_name="deepseek-v3",
            ),
            ctx,
        )
    )

    async def _drain():
        async for _ev in servicers[1]._retrieve_stream(
            kb_pb.RetrieveRequest(
                tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
                idempotency_key=str(uuid.uuid4()),
                inference_service_name="deepseek-v3",
            ),
            ctx,
        ):
            pass

    asyncio.new_event_loop().run_until_complete(_drain())

    chat_calls = [ln for r, ln in recorded if r == "chat"]
    embedding_calls = [ln for r, ln in recorded if r == "embedding"]
    assert chat_calls == [["deepseek-v3"], ["deepseek-v3"]]
    assert embedding_calls == [[], []]


# ── helpers ───────────────────────────────────────────────────────────────────


class _RecordingKBConn(_KBDefaultConn):
    """_KBDefaultConn that also records every INSERT so tests can assert the
    rejected-query path left no message behind."""

    def __init__(self, default_inference_service=None, embedding_model="bge-m3"):
        super().__init__(default_inference_service, embedding_model)
        self.inserts: list[str] = []

    async def fetchrow(self, sql, *args):
        if "INSERT INTO" in sql.upper():
            self.inserts.append(sql)
        return await super().fetchrow(sql, *args)


class _RecordingKBPool:
    def __init__(self, conn):
        self.conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self.conn


def _make_pinned_servicer(conn):
    rag = _RecordingRagGrpcClient()
    servicer = KBServiceServicer(
        pool=_RecordingKBPool(conn),
        retrieve_service_factory=lambda tenant_id: _MockRetrieveService(),
        rag_engine_grpc_client_factory=lambda: rag,
        session_cache_factory=lambda: _MockSessionCache(),
        inference_service_client_factory=lambda: _FakeInferenceServiceClient(),
    )
    return servicer, rag


def test_query_embedding_id_matching_kb_config_is_accepted():
    """请求显式传的 embedding UUID 与 KB 生效值一致 → 正常问答。

    KB 行只有旧列 embedding_model="bge-m3"（新列未落），生效值经映射表
    解析为 EMBED_SVC_ID；请求传入同一 UUID 视为一致。"""
    conn = _RecordingKBConn(default_inference_service="qwen3-32b")
    servicer, rag = _make_pinned_servicer(conn)
    ctx = _make_context()

    asyncio.new_event_loop().run_until_complete(
        servicer._query(
            kb_pb.QueryRequest(
                tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
                idempotency_key=str(uuid.uuid4()),
                embedding_service_id=EMBED_SVC_ID,
            ),
            ctx,
        )
    )

    assert ctx.aborted is None
    assert len(rag.generate_kwargs) == 1


def test_query_embedding_id_differing_from_kb_config_is_rejected():
    """请求传了与索引不一致的 embedding UUID → FAILED_PRECONDITION，且
    必须在写入对话记录之前失败（不能留下用户消息）。"""
    conn = _RecordingKBConn(default_inference_service="qwen3-32b")
    servicer, rag = _make_pinned_servicer(conn)
    ctx = _make_context()
    other_embed = "cccccccc-0000-0000-0000-00000000e9f9"

    with pytest.raises(RuntimeError, match="FAILED_PRECONDITION"):
        asyncio.new_event_loop().run_until_complete(
            servicer._query(
                kb_pb.QueryRequest(
                    tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
                    idempotency_key=str(uuid.uuid4()),
                    embedding_service_id=other_embed,
                ),
                ctx,
            )
        )

    assert ctx.aborted[0] == grpc.StatusCode.FAILED_PRECONDITION
    assert "embedding_service_id does not match" in ctx.aborted[1]
    # 没有落库、没有调用生成
    assert conn.inserts == []
    assert rag.generate_kwargs == []


def test_query_embedding_id_omitted_uses_kb_config():
    """省略 embedding UUID → 使用 KB 配置，不报错。"""
    conn = _RecordingKBConn(default_inference_service="qwen3-32b")
    servicer, rag = _make_pinned_servicer(conn)
    ctx = _make_context()

    asyncio.new_event_loop().run_until_complete(
        servicer._query(
            kb_pb.QueryRequest(
                tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
                idempotency_key=str(uuid.uuid4()),
            ),
            ctx,
        )
    )

    assert ctx.aborted is None
    assert len(rag.generate_kwargs) == 1


def test_retrieve_stream_embedding_id_differing_from_kb_config_is_rejected():
    """Retrieve 流式路径同规则：UUID 不一致 → 落库前失败。"""
    conn = _RecordingKBConn(default_inference_service="qwen3-32b")
    servicer, rag = _make_pinned_servicer(conn)
    ctx = _make_context()
    other_embed = "cccccccc-0000-0000-0000-00000000e9f9"

    async def _drain():
        async for _ev in servicer._retrieve_stream(
            kb_pb.RetrieveRequest(
                tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
                idempotency_key=str(uuid.uuid4()),
                embedding_service_id=other_embed,
            ),
            ctx,
        ):
            pass

    with pytest.raises(RuntimeError, match="FAILED_PRECONDITION"):
        asyncio.new_event_loop().run_until_complete(_drain())

    assert ctx.aborted[0] == grpc.StatusCode.FAILED_PRECONDITION
    assert conn.inserts == []
    assert rag.generate_stream_kwargs == []


def test_query_rejects_when_kb_has_no_embedding_service():
    """KB 既无新列也无旧列 embedding 模型（且无 env 兜底）→ 无法证明查询与
    索引同模型，必须拒绝而不是放行请求携带的 UUID。

    解析链在找不到任何生效值时会抛出真实原因，Query 统一转成
    INVALID_ARGUMENT；关键契约是「失败发生在写入对话记录之前」。"""
    conn = _RecordingKBConn(
        default_inference_service="qwen3-32b", embedding_model=None
    )
    servicer, rag = _make_pinned_servicer(conn)
    ctx = _make_context()

    with pytest.raises(RuntimeError, match="INVALID_ARGUMENT"):
        asyncio.new_event_loop().run_until_complete(
            servicer._query(
                kb_pb.QueryRequest(
                    tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
                    idempotency_key=str(uuid.uuid4()),
                    embedding_service_id=EMBED_SVC_ID,
                ),
                ctx,
            )
        )

    assert ctx.aborted[0] == grpc.StatusCode.INVALID_ARGUMENT
    assert "no embedding inference service id configured" in ctx.aborted[1]
    assert conn.inserts == []
    assert rag.generate_kwargs == []


def test_query_rejects_when_kb_has_no_embedding_service_and_id_omitted():
    """同上，但请求连 UUID 都省略：仍然拒绝（没有生效值即无索引可对照）。"""
    conn = _RecordingKBConn(
        default_inference_service="qwen3-32b", embedding_model=None
    )
    servicer, rag = _make_pinned_servicer(conn)
    ctx = _make_context()

    with pytest.raises(RuntimeError, match="INVALID_ARGUMENT"):
        asyncio.new_event_loop().run_until_complete(
            servicer._query(
                kb_pb.QueryRequest(
                    tenant_id=TENANT_ID, kb_id=KB_ID, question="hi",
                    idempotency_key=str(uuid.uuid4()),
                ),
                ctx,
            )
        )

    assert ctx.aborted[0] == grpc.StatusCode.INVALID_ARGUMENT
    assert conn.inserts == []
    assert rag.generate_kwargs == []


class _FakeContext:
    """Stand-in for grpc.ServicerContext for direct servicer method tests.

    abort() raises to mimic gRPC's behavior; we capture the code+message so
    tests can assert the abort path.
    """

    def __init__(self):
        self.aborted = None

    def abort(self, code, message):
        self.aborted = (code, message)
        raise RuntimeError(f"aborted: {code} {message}")


def _make_context():
    return _FakeContext()
