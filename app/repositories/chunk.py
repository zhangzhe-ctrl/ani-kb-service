"""kb_chunks repository (SPEC §2.4, §3.1, §8.1).

kb-service owns kb_chunks: it reads them for keyword (pg_trgm) retrieval
(FR-7 mixed retrieval) and, after the RAG architecture refactor (Plan §3.2),
also writes them. This repository exposes read + keyword-search + batch
write/delete APIs.

keyword_search was refactored (Plan §3.2) to use jieba tokenization +
multi-token OR + token-coverage normalization, matching rag-engine's
PgTrgmRetriever behavior. write_chunks/delete_chunks_by_doc were migrated
from rag-engine's `repositories/chunks.py`.
"""
from __future__ import annotations

import json
import re
import uuid
from typing import Any

import asyncpg

from .cursor import parse_chunk_cursor
from .rls import set_tenant_context

# Minimal CJK stop-words dropped from segmented keyword queries. These are the
# common auxiliary/empty words that add no trigram signal to a pg_trgm match.
# Mirrors rag-engine `_CJK_STOPWORDS` (retrieve_service.py) so the refactored
# kb-service keyword_search matches rag-engine PgTrgmRetriever behavior.
#
# NOTE: this must be a tuple of WORDS, not a single string. ``frozenset("...")``
# over a string yields individual characters, so a multi-char stop-word like
# "什么" could never match a token (all tokens are len>=2) and the whole
# stop-word list was dead code.
_CJK_STOPWORDS = frozenset((
    "的", "了", "是", "在", "有", "和", "与", "及", "或", "而", "并且", "为",
    "把", "我", "你", "他", "她", "它", "我们", "他们", "一个", "不", "也",
    "这", "那么", "什么", "怎么", "怎么样", "如何", "哪些", "原理", "提供",
    "支持", "包含", "需要", "要求", "请问", "请", "回答", "跟", "之间",
    "同时", "进行", "以及", "从而", "因此", "所以", "可以", "能够", "应该",
    "更", "就", "得",
))

_CJK_RE = re.compile(r"[\u4e00-\u9fff]")
_ASCII_WORD_RE = re.compile(r"[0-9A-Za-z]")


def _tokenize_cn_keywords(query: str) -> list[str]:
    """Chinese-tokenize a keyword query for pg_trgm matching.

    Ported from rag-engine `retrieve_service._tokenize_cn_keywords`
    (Plan §3.2 requires matching behavior). Tokens shorter than 2 chars,
    pure-punctuation tokens and stop-words are dropped; duplicates removed
    (order-preserving). Uses jieba.lcut with a punctuation-split fallback
    when jieba is unavailable.

    ASCII terms (``rag-engine``, ``Milvus``, ``ANI`` …) are kept: technical
    documents mix Latin acronyms into Chinese questions, and dropping them
    left the query with only stop-word-level CJK tokens, so pg_trgm never
    matched anything.
    """
    try:
        import jieba

        raw_tokens = jieba.lcut(query) if query else []
    except Exception:  # noqa: BLE001  (jieba import/init failure → fallback)
        # Do not split on ASCII letters/digits — the fallback must keep the
        # same ASCII terms as the jieba path.
        raw_tokens = re.split(
            r"[，。？！、；：,\s（）()\[\]{}<>「」『』\"'|/\\]", query
        )
    tokens: list[str] = []
    seen: set[str] = set()
    for tok in raw_tokens:
        t = tok.strip()
        if len(t) < 2:
            continue
        if t in _CJK_STOPWORDS:
            continue
        # keep CJK tokens and ASCII alphanumeric terms; drop punctuation runs
        if not (_CJK_RE.search(t) or _ASCII_WORD_RE.search(t)):
            continue
        if t in seen:
            continue
        seen.add(t)
        tokens.append(t)
    return tokens


async def get_parent_chunk(
    conn: asyncpg.Connection, *, tenant_id: str, parent_chunk_id: str
) -> dict[str, Any] | None:
    """SELECT one parent chunk (id + content) by id (tenant-scoped, #054).

    Backfill helper for hybrid retrieval (retrieve_service._DbParentLookup,
    Plan §4.2). Migrated out of the service layer so all kb_chunks SQL lives
    in this repository (ADR §五-阶段1-6, #054 SQL-centralization gate).
    Returns ``{chunk_id, content}`` or None; cross-tenant ids never match.
    """
    async with conn.transaction():
        await set_tenant_context(conn, tenant_id)
        row = await conn.fetchrow(
            """
            SELECT id::text AS chunk_id, content
              FROM kb_chunks
             WHERE id = $1 AND chunk_type = 'parent' AND tenant_id = $2
            """,
            _to_uuid(parent_chunk_id, field="parent_chunk_id"),
            uuid.UUID(tenant_id),
        )
    return dict(row) if row else None


async def list_parent_chunks(
    conn: asyncpg.Connection, *, tenant_id: str, doc_id: str
) -> list[dict[str, Any]]:
    """SELECT all parent chunks (id + content) of a document (tenant-scoped, #054).

    Backfill helper for hybrid retrieval (retrieve_service._DbParentLookup,
    Plan §4.2); ORDER BY id keeps the legacy deterministic ordering.
    Cross-tenant doc ids return an empty list.
    """
    async with conn.transaction():
        await set_tenant_context(conn, tenant_id)
        rows = await conn.fetch(
            """
            SELECT id::text AS chunk_id, content
              FROM kb_chunks
             WHERE doc_id = $1 AND chunk_type = 'parent' AND tenant_id = $2
             ORDER BY id
            """,
            _to_uuid(doc_id, field="doc_id"),
            uuid.UUID(tenant_id),
        )
    return [dict(r) for r in rows]


async def get_chunk(
    conn: asyncpg.Connection, *, tenant_id: str, chunk_id: str
) -> dict[str, Any] | None:
    """SELECT a single kb_chunks row by id (tenant-scoped, #054)."""
    async with conn.transaction():
        await set_tenant_context(conn, tenant_id)
        row = await conn.fetchrow(
            """
            SELECT id, tenant_id, kb_id, doc_id, parent_chunk_id, chunk_type,
                   content, parent_content, page_number, content_type,
                   file_name, token_count, custom_metadata, created_at
              FROM kb_chunks
             WHERE id = $1 AND tenant_id = $2
            """,
            uuid.UUID(chunk_id),
            uuid.UUID(tenant_id),
        )
    return dict(row) if row else None


async def list_chunks_by_doc(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    doc_id: str,
    limit: int = 100,
) -> list[dict[str, Any]]:
    """List all chunks for a document (tenant-scoped, #054)."""
    async with conn.transaction():
        await set_tenant_context(conn, tenant_id)
        rows = await conn.fetch(
            """
            SELECT id, tenant_id, kb_id, doc_id, parent_chunk_id, chunk_type,
                   content, parent_content, page_number, content_type,
                   file_name, token_count, custom_metadata, created_at
              FROM kb_chunks
             WHERE kb_id = $1 AND doc_id = $2 AND tenant_id = $3
             ORDER BY created_at ASC
             LIMIT $4
            """,
            uuid.UUID(kb_id),
            uuid.UUID(doc_id),
            uuid.UUID(tenant_id),
            limit,
        )
    return [dict(r) for r in rows]


async def list_chunks_by_doc_paged(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    doc_id: str,
    chunk_type: str | None = None,
    limit: int = 50,
    cursor: str | None = None,
) -> list[dict[str, Any]]:
    """List chunks of a document with keyset pagination (SPEC §5.1 #11).

    ORDER BY id ASC, cursor = last chunk id, next-page condition
    ``id > $cursor``. Optional chunk_type filter (child | parent |
    doc_summary) is validated by the servicer before reaching here.
    Tenant-scoped (#054): every branch carries ``tenant_id = $N``.
    """
    async with conn.transaction():
        await set_tenant_context(conn, tenant_id)
        if chunk_type and cursor:
            rows = await conn.fetch(
                """
                SELECT id, tenant_id, kb_id, doc_id, parent_chunk_id, chunk_type,
                       content, parent_content, page_number, content_type,
                       file_name, token_count, custom_metadata, created_at
                  FROM kb_chunks
                 WHERE kb_id = $1 AND doc_id = $2 AND tenant_id = $3 AND chunk_type = $4
                   AND id > $5
                 ORDER BY id ASC
                 LIMIT $6
                """,
                uuid.UUID(kb_id),
                uuid.UUID(doc_id),
                uuid.UUID(tenant_id),
                chunk_type,
                parse_chunk_cursor(cursor),
                limit,
            )
        elif chunk_type:
            rows = await conn.fetch(
                """
                SELECT id, tenant_id, kb_id, doc_id, parent_chunk_id, chunk_type,
                       content, parent_content, page_number, content_type,
                       file_name, token_count, custom_metadata, created_at
                  FROM kb_chunks
                 WHERE kb_id = $1 AND doc_id = $2 AND tenant_id = $3 AND chunk_type = $4
                 ORDER BY id ASC
                 LIMIT $5
                """,
                uuid.UUID(kb_id),
                uuid.UUID(doc_id),
                uuid.UUID(tenant_id),
                chunk_type,
                limit,
            )
        elif cursor:
            rows = await conn.fetch(
                """
                SELECT id, tenant_id, kb_id, doc_id, parent_chunk_id, chunk_type,
                       content, parent_content, page_number, content_type,
                       file_name, token_count, custom_metadata, created_at
                  FROM kb_chunks
                 WHERE kb_id = $1 AND doc_id = $2 AND tenant_id = $3 AND id > $4
                 ORDER BY id ASC
                 LIMIT $5
                """,
                uuid.UUID(kb_id),
                uuid.UUID(doc_id),
                uuid.UUID(tenant_id),
                parse_chunk_cursor(cursor),
                limit,
            )
        else:
            rows = await conn.fetch(
                """
                SELECT id, tenant_id, kb_id, doc_id, parent_chunk_id, chunk_type,
                       content, parent_content, page_number, content_type,
                       file_name, token_count, custom_metadata, created_at
                  FROM kb_chunks
                 WHERE kb_id = $1 AND doc_id = $2 AND tenant_id = $3
                 ORDER BY id ASC
                 LIMIT $4
                """,
                uuid.UUID(kb_id),
                uuid.UUID(doc_id),
                uuid.UUID(tenant_id),
                limit,
            )
    return [dict(r) for r in rows]


async def keyword_search(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    query: str,
    limit: int = 10,
) -> list[dict[str, Any]]:
    """Keyword search on kb_chunks.content using pg_trgm + jieba (tenant-filtered).

    [Plan §3.2 refactor] jieba tokenization + multi-token OR + token-coverage
    normalization, matching rag-engine's `PgTrgmRetriever`
    (`retrieve_service.py` `_execute_pg_trgm_search_tx`) behavior:
      - tokenize the query with jieba (dedup, order-preserving)
      - for each token build `content % $i` (trigram similarity) and accumulate
        `similarity(content, $i)` into sum_sim and `(... > 0)::int` into n_hits
      - score = min(1.0, n_hits / n_tokens)  (token coverage normalization)

    Signature unchanged. Returns rows with the same shape as before plus
    `score` (the normalized coverage score) instead of the raw `rank`.
    """
    # Tokenize (dedup, order-preserving, CJK-only, stop-words dropped) —
    # matches rag-engine's `_tokenize_cn_keywords` exactly.
    tokens = _tokenize_cn_keywords(query)
    if not tokens:
        return []
    n_tokens = len(tokens)

    # Parameter layout: tokens occupy $1..$n, kb_id=$(n+1),
    # tenant_id=$(n+2), limit=$(n+3).
    params: list[Any] = []
    where: list[str] = []
    score_exprs: list[str] = []
    hit_exprs: list[str] = []
    for i, tok in enumerate(tokens, start=1):
        params.append(tok)
        where.append(f"content % ${i}")
        sim_expr = f"coalesce(similarity(content, ${i}), 0)"
        score_exprs.append(sim_expr)
        hit_exprs.append(f"({sim_expr} > 0)::int")
    sum_sql = "(" + " + ".join(score_exprs) + ")"
    hits_sql = "(" + " + ".join(hit_exprs) + ")"

    async with conn.transaction():
        await set_tenant_context(conn, tenant_id)
        await conn.execute(
            "SELECT set_config('pg_trgm.similarity_threshold', '0.0', true)"
        )
        rows = await conn.fetch(
            f"""
            SELECT id::text AS chunk_id, content, parent_content,
                   parent_chunk_id::text AS parent_chunk_id,
                   doc_id::text AS doc_id, file_name, page_number,
                   content_type, chunk_type,
                   {sum_sql} AS sum_sim,
                   {hits_sql} AS n_hits
              FROM kb_chunks
             WHERE kb_id = ${n_tokens + 1} AND tenant_id = ${n_tokens + 2}
               AND chunk_type = 'child'
               AND ({" OR ".join(where)})
            ORDER BY n_hits DESC, sum_sim DESC
            LIMIT ${n_tokens + 3}
            """,
            *(params + [uuid.UUID(kb_id), uuid.UUID(tenant_id), limit]),
        )
        # Normalize: score = min(1.0, n_hits / n_tokens) (rag-engine line 209).
        out: list[dict[str, Any]] = []
        for r in rows:
            d = dict(r)
            d["score"] = min(1.0, (d["n_hits"] or 0) / n_tokens)
            out.append(d)
        return out


async def count_chunks_by_doc(
    conn: asyncpg.Connection, *, tenant_id: str, kb_id: str, doc_id: str
) -> int:
    """Count chunks for a document (tenant-scoped, #054)."""
    async with conn.transaction():
        await set_tenant_context(conn, tenant_id)
        return await conn.fetchval(
            """
            SELECT count(*) FROM kb_chunks
             WHERE kb_id = $1 AND doc_id = $2 AND tenant_id = $3
            """,
            uuid.UUID(kb_id),
            uuid.UUID(doc_id),
            uuid.UUID(tenant_id),
        )


# ── write / delete (migrated from rag-engine repositories/chunks.py, Plan §3.2) ──


def _to_uuid(value: str, *, field: str) -> uuid.UUID:
    """Parse a UUID string with a clear error message."""
    try:
        return uuid.UUID(value)
    except (ValueError, AttributeError, TypeError) as exc:
        raise ValueError(f"invalid UUID for {field!r}: {value!r}") from exc


def _row(
    *,
    chunk_id: str,
    tenant_id: str,
    kb_id: str,
    doc_id: str,
    chunk_type: str,
    content: str,
    file_name: str,
    page_number: int | None = None,
    content_type: str | None = None,
    parent_chunk_id: str | None = None,
    parent_content: str | None = None,
    token_count: int | None = None,
    custom_metadata: dict[str, Any] | None = None,
) -> tuple[Any, ...]:
    """Build one INSERT tuple bound to the kb_chunks column order."""
    return (
        _to_uuid(chunk_id, field="chunk_id"),
        _to_uuid(tenant_id, field="tenant_id"),
        _to_uuid(kb_id, field="kb_id"),
        _to_uuid(doc_id, field="doc_id"),
        _to_uuid(parent_chunk_id, field="parent_chunk_id") if parent_chunk_id else None,
        chunk_type,
        content,
        parent_content,
        page_number,
        content_type,
        file_name,
        token_count,
        json.dumps(custom_metadata or {}, default=str),
    )


_INSERT_SQL = """
INSERT INTO kb_chunks (
    id, tenant_id, kb_id, doc_id, parent_chunk_id, chunk_type,
    content, parent_content, page_number, content_type,
    file_name, token_count, custom_metadata
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
"""


async def write_chunks(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    doc_id: str,
    file_name: str,
    parents: list[dict[str, Any]],
    children: list[dict[str, Any]],
    summaries: list[dict[str, Any]] | None = None,
) -> int:
    """Batched INSERT of parent + child (+ optional summary) chunks (tenant-filtered).

    Migrated from rag-engine `repositories/chunks.py` (Plan §3.2). Parents are
    inserted first (children reference their ``parent_chunk_id`` via FK), then
    children, then any doc-summary chunks. All inserts run inside a single
    transaction; every row carries the tenant_id explicitly (#054).

    Each input dict is duck-typed: chunk_id, content, content_type,
    page_number, parent_chunk_id, parent_content, token_count, metadata.
    Returns the total number of inserted rows.
    """
    rows: list[tuple[Any, ...]] = []
    # Parents first so child FK references resolve.
    for p in parents:
        rows.append(
            _row(
                chunk_id=p["chunk_id"],
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_id=doc_id,
                chunk_type="parent",
                content=p["content"],
                file_name=file_name,
                page_number=p.get("page_number"),
                content_type=p.get("content_type"),
                parent_chunk_id=None,
                parent_content=None,
                token_count=p.get("token_count"),
                custom_metadata=p.get("metadata"),
            )
        )
    # Children: parent_chunk_id + parent_content denormalized (SPEC §5.1).
    for c in children:
        rows.append(
            _row(
                chunk_id=c["chunk_id"],
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_id=doc_id,
                chunk_type="child",
                content=c["content"],
                file_name=file_name,
                page_number=c.get("page_number"),
                content_type=c.get("content_type"),
                parent_chunk_id=c.get("parent_chunk_id"),
                parent_content=c.get("parent_content"),
                token_count=c.get("token_count"),
                custom_metadata=c.get("metadata"),
            )
        )
    # Doc-summary chunks (chunk_type=doc_summary).
    for s in summaries or []:
        rows.append(
            _row(
                chunk_id=s["chunk_id"],
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_id=doc_id,
                chunk_type="doc_summary",
                content=s["content"],
                file_name=file_name,
                page_number=s.get("page_number"),
                content_type=s.get("content_type"),
                parent_chunk_id=s.get("parent_chunk_id"),
                parent_content=s.get("parent_content"),
                token_count=s.get("token_count"),
                custom_metadata=s.get("metadata"),
            )
        )

    if not rows:
        return 0

    async with conn.transaction():
        await set_tenant_context(conn, tenant_id)
        await conn.executemany(_INSERT_SQL, rows)
    return len(rows)


async def delete_chunks_by_doc(
    conn: asyncpg.Connection,
    *,
    tenant_id: str,
    kb_id: str,
    doc_id: str,
) -> int:
    """Delete all chunks for a document (tenant-scoped, in-transaction).

    Migrated from rag-engine `repositories/chunks.py` (Plan §3.2). Used by
    reparse (idempotency): clear prior chunks before re-writing. Returns the
    number of deleted rows. #054: the explicit tenant filter keeps another
    tenant's chunks safe even if they share the same kb_id/doc_id UUIDs.
    """
    async with conn.transaction():
        await set_tenant_context(conn, tenant_id)
        result = await conn.execute(
            """
            DELETE FROM kb_chunks
             WHERE kb_id = $1 AND doc_id = $2 AND tenant_id = $3
            """,
            _to_uuid(kb_id, field="kb_id"),
            _to_uuid(doc_id, field="doc_id"),
            _to_uuid(tenant_id, field="tenant_id"),
        )
    # asyncpg returns "DELETE N" — parse the count.
    try:
        return int(result.split()[-1])
    except (ValueError, IndexError):
        return 0
