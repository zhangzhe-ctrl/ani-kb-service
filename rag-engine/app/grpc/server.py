"""rag-engine gRPC server — Parse/Embed/Generate/GenerateStream RPCs
(RAG-REFACTOR-STEP-2 / Plan §2.2-§2.5).

Implements the gRPC service defined in ``rag.proto``:

* ``Parse`` — stateless document parse + chunk (download_url → chunks + images).
* ``Embed`` — stateless embedding (texts → vectors_flat).
* ``Generate`` — stateless LLM completion (question + context + history → answer).
* ``GenerateStream`` — streaming variant of Generate.

The stateless RPCs do NOT depend on LlamaIndex (Plan §2.3-§2.4).

Error mapping (SPEC §4.4)::

    INVALID_ARGUMENT  — question empty / top_k out of range
    NOT_FOUND         — kb_id collection missing (handled by retriever)
    UNAVAILABLE       — vLLM unavailable
    DEADLINE_EXCEEDED — LLM timeout

The server runs on a background thread with its own ``grpc.aio`` event loop
so it cooperates with FastAPI's event loop when both are started in the same
process (``main.py`` starts the gRPC server in a separate thread to keep
the FastAPI loop responsive).
"""
from __future__ import annotations

import asyncio
import inspect
import json
import logging
import os
import re
import threading
import uuid
from collections.abc import AsyncGenerator
from contextlib import aclosing
from typing import TYPE_CHECKING, TypedDict

import grpc

from app.core.config import settings
from app.core.embeddings import close_embed_models
from app.core.errors import MissingRuntimeEndpoint
from app.grpc import rag_pb2 as rag_pb
from app.grpc import rag_pb2_grpc as rag_grpc

if TYPE_CHECKING:
    from app.services.chunk_service import ChildChunk, ParentChunk
    from app.services.embed_rpc_service import EmbedRPCService
    from app.services.generate_rpc_service import GenerateRPCService
    from app.services.parse_service import ParseService

logger = logging.getLogger(__name__)

# gRPC server default bind address. Override via settings.grpc_bind_addr.
DEFAULT_GRPC_BIND = "[::]:50052"

# Default child chunk size for Parse RPC when request.chunk_size is 0.
DEFAULT_PARSE_CHUNK_SIZE = 1024

# P3: httpx download timeout (seconds) — prevents indefinite hang on slow
# download URLs. gRPC client deadline will still apply as an outer bound.
DOWNLOAD_TIMEOUT_SECONDS = 120.0

# max_tokens=0 (unset) means "no completion cap" — the LLM backend (vLLM)
# decides how many tokens to generate for each call.

# Markdown image references carrying a raw ``image://`` URL. In the current
# object model ``object_id`` is ``{bucket}/{key}`` (contains ``/``), so the
# match must accept any URL body — not just the legacy uuid form. Matches are
# stripped from md/txt text nodes (R3-A: objects are kb-owned, rag-engine
# cannot resolve them).
_IMAGE_REF_STRIP_RE = re.compile(r"!\[[^\]]*\]\(image://[^)]*\)")

# File types whose text nodes may contain ``image://`` references.
_IMAGE_REF_STRIP_TYPES = frozenset({"md", "txt"})


class _ImageChunk(TypedDict):
    """Raw image bytes extracted from PDF/Office documents."""

    image_bytes: bytes
    image_format: str
    placeholder: str


def _to_dicts(
    request: rag_pb.GenerateRequest,
) -> tuple[list[dict], list[dict], int]:
    """Convert a ``GenerateRequest`` into the service-layer dict form.

    Shared by ``Generate`` and ``GenerateStream`` so both RPCs interpret the
    proto identically (context/history fields, ``max_tokens`` default).
    """
    context_dicts = [
        {
            "chunk_id": c.chunk_id,
            "doc_id": c.doc_id,
            "file_name": c.file_name,
            "page": c.page,
            "content": c.content,
            "score": c.score,
        }
        for c in request.context
    ]
    history_dicts = [
        {"role": m.role, "content": m.content}
        for m in request.history
    ]
    # 0 = unset → no completion cap; the LLM backend decides (caller may
    # override by sending a positive max_tokens).
    max_tokens = request.max_tokens
    return context_dicts, history_dicts, max_tokens


# Time shaved off the caller's gRPC deadline before handing it to the
# generate service — covers transmitting the answer back over gRPC.
RPC_DEADLINE_RESERVE_SECONDS = 2.0


async def _rpc_time_remaining(context: grpc.aio.ServicerContext) -> float | None:
    """Caller's remaining gRPC deadline minus a transmission reserve.

    Handles both sync and coroutine ``time_remaining`` implementations and
    contexts without the method (tests). Returns ``None`` when the RPC
    carries no deadline — the generate service then falls back to its
    internal budget (review PR#9 复审 #2).
    """
    fn = getattr(context, "time_remaining", None)
    if not callable(fn):
        return None
    try:
        value = fn()
        if inspect.isawaitable(value):
            value = await value
    except Exception:  # noqa: BLE001 — deadline query is best-effort
        return None
    if value is None or value <= RPC_DEADLINE_RESERVE_SECONDS:
        return None
    return value - RPC_DEADLINE_RESERVE_SECONDS


class RagEngineServicer(rag_grpc.RagEngineServicer):
    """Implements the stateless Parse/Embed/Generate/GenerateStream RPCs.

    The servicer lazily initializes stateless service instances (ParseService,
    EmbedRPCService, GenerateRPCService) on first use and reuses them across
    requests to avoid leaking httpx connection pools.
    """

    def __init__(self) -> None:
        # P6: Reuse stateless service instances across requests to avoid
        # leaking httpx connection pools on every RPC call.
        self._lock = threading.Lock()
        self._parse_svc: ParseService | None = None
        self._embed_svc: EmbedRPCService | None = None
        self._generate_svc: GenerateRPCService | None = None

    def close(self) -> None:
        """Release cached HTTP clients held by the lazily created services.

        ``GrpcServer.stop()`` calls this so process shutdown closes the
        httpx connection pools inside ``GenerateRPCService`` (OpenAI clients)
        and the module-level embedding adapter cache instead of leaking them
        on container restart. With R4-b both caches are per-endpoint, so
        draining them here is what stops a rolling restart from accumulating
        pools across KBs.
        """
        svc = self._generate_svc
        if svc is not None:
            try:
                svc.close()
            except Exception:  # noqa: BLE001, S110 — best-effort close
                pass
        try:
            close_embed_models()
        except Exception:  # noqa: BLE001, S110 — best-effort close
            pass
        self._parse_svc = None
        self._embed_svc = None
        self._generate_svc = None

    def _get_generate_svc(self) -> GenerateRPCService:
        """Return the shared GenerateRPCService (double-checked locking)."""
        if self._generate_svc is None:
            with self._lock:
                if self._generate_svc is None:  # DCL: second check
                    from app.services.generate_rpc_service import GenerateRPCService

                    self._generate_svc = GenerateRPCService()
        return self._generate_svc

    # ── Parse RPC (Plan §2.2) ──────────────────────────────────────────────

    async def Parse(
        self,
        request: rag_pb.ParseRequest,
        context: grpc.aio.ServicerContext,
    ) -> rag_pb.ParseResponse:
        """Stateless document parse + chunk (Plan §2.2).

        Downloads from ``download_url`` to a temp file, reuses
        ``ParseService.parse`` + ``ChunkService.chunk``, extracts image bytes
        (PDF/Office), and returns ``ParsedChunk`` list (parents + children +
        images). Summary is NOT generated here (kb-service orchestrates it
        via Generate RPC).
        """
        if not request.download_url:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, "download_url is required"
            )
            return  # type: ignore[return-value]
        if not request.file_name:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT, "file_name is required"
            )
            return  # type: ignore[return-value]

        import tempfile

        import httpx

        from app.services.chunk_service import ChunkService
        from app.services.parse_service import ParseService

        chunk_size = request.chunk_size if request.chunk_size else DEFAULT_PARSE_CHUNK_SIZE
        # Determine file extension for temp file suffix.
        ext = request.file_type or os.path.splitext(request.file_name)[1]
        if ext and not ext.startswith("."):
            ext = "." + ext
        # Normalized file type (no dot, lowercase) shared by the md/txt image
        # reference stripping and ``_extract_image_bytes``.
        file_type = (ext or "").lstrip(".").lower()

        # 1. Download to temp file (httpx streaming, P3: with timeout).
        with tempfile.NamedTemporaryFile(suffix=ext or ".tmp", delete=False) as f:
            temp_path = f.name
            download_error: Exception | None = None
            try:
                async with (
                    httpx.AsyncClient(timeout=DOWNLOAD_TIMEOUT_SECONDS) as client,
                    client.stream("GET", request.download_url) as resp,
                ):
                    resp.raise_for_status()
                    async for chunk in resp.aiter_bytes():
                        f.write(chunk)
            except Exception as exc:  # noqa: BLE001
                download_error = exc

        if download_error is not None:
            _safe_unlink(temp_path)
            await context.abort(
                grpc.StatusCode.INTERNAL, f"download failed: {download_error}"
            )
            return  # type: ignore[return-value]

        try:
            # 2. Parse + chunk (offload blocking calls to thread).
            # P6: Reuse ParseService instance (stateless for RPC path).
            if self._parse_svc is None:
                with self._lock:
                    if self._parse_svc is None:  # DCL: second check
                        self._parse_svc = ParseService(uploader=None)
            nodes = await asyncio.to_thread(self._parse_svc.parse, temp_path, "")

            # For md/txt files, strip raw ``image://`` references from text
            # nodes — they are unresolvable in rag-engine (R3-A: objects are
            # kb-owned) and must not leak into kb_chunks.
            if file_type in _IMAGE_REF_STRIP_TYPES:
                for node in nodes:
                    if node.content_type == "text":
                        node.content = _IMAGE_REF_STRIP_RE.sub("", node.content).strip()

            chunk_svc = ChunkService(parent_chunk_size=chunk_size)
            parents, children = await asyncio.to_thread(chunk_svc.chunk, nodes)

            # 3. Extract image bytes (independent of parse_service uploader).
            # md image:// references carry no embedded bytes and are stripped
            # from text nodes above (R3-A: no Core Gateway download path).
            image_chunks = await asyncio.to_thread(
                _extract_image_bytes, temp_path, file_type,
            )

            # 4. Assemble ParsedChunk list.
            chunks = _build_parse_chunks(parents, children, image_chunks)
            return rag_pb.ParseResponse(chunks=chunks)
        except ValueError as exc:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
            return  # type: ignore[return-value]
        except Exception as exc:
            logger.exception("rag-engine Parse failed")
            await context.abort(grpc.StatusCode.INTERNAL, str(exc))
            return  # type: ignore[return-value]
        finally:
            _safe_unlink(temp_path)

    # ── Embed RPC (Plan §2.3) ──────────────────────────────────────────────

    async def Embed(
        self,
        request: rag_pb.EmbedRequest,
        context: grpc.aio.ServicerContext,
    ) -> rag_pb.EmbedResponse:
        """Stateless embedding (Plan §2.3).

        Calls ``OpenAICompatibleEmbedding.get_text_embedding_batch`` directly
        (no LlamaIndex). Returns flattened vectors + dimension + count.

        R4-b fail-fast: ``runtime_endpoint`` is mandatory — rag-engine has no
        server-side fallback endpoint, so a request without it is rejected
        with INVALID_ARGUMENT. An empty batch touches no endpoint and still
        short-circuits to an empty response.
        """
        if not request.texts:
            return rag_pb.EmbedResponse(vectors_flat=[], dimension=0, count=0)
        if not request.runtime_endpoint.strip():
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "runtime_endpoint is required (R4-b: no server fallback)",
            )
            return  # type: ignore[return-value]

        from app.core.config import EMBED_SAFE_CHARS
        from app.services.embed_rpc_service import EmbedRPCService

        if self._embed_svc is None:
            with self._lock:
                if self._embed_svc is None:  # DCL: second check
                    self._embed_svc = EmbedRPCService()
        svc = self._embed_svc
        try:
            # Bug B fix, layer 2: single choke point — clamp every text to
            # EMBED_SAFE_CHARS so no input (summary, oversized atomic table
            # block, caller error) can exceed the model's context limit.
            texts = [t[:EMBED_SAFE_CHARS] for t in request.texts]
            vectors, dim = await asyncio.to_thread(
                svc.embed, texts, request.model, request.runtime_endpoint
            )
        except MissingRuntimeEndpoint as exc:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
            return  # type: ignore[return-value]
        except Exception as exc:
            logger.exception("rag-engine Embed failed")
            await context.abort(grpc.StatusCode.INTERNAL, str(exc))
            return  # type: ignore[return-value]

        # Flatten: vectors_flat[i * dim + j] = j-th dim of i-th text.
        vectors_flat: list[float] = []
        for vec in vectors:
            vectors_flat.extend(vec)
        return rag_pb.EmbedResponse(
            vectors_flat=vectors_flat,
            dimension=dim,
            count=len(vectors),
        )

    # ── Generate RPC (Plan §2.4) ───────────────────────────────────────────

    async def Generate(
        self,
        request: rag_pb.GenerateRequest,
        context: grpc.aio.ServicerContext,
    ) -> rag_pb.GenerateResponse:
        """Stateless LLM generation (Plan §2.4).

        Pure Python ``openai`` SDK + CompactAndRefine context truncation
        reproduction. History includes current-turn user message; question is
        appended as final USER (reproduces ``{query_str}`` template).

        R4-b fail-fast: ``runtime_endpoint`` is mandatory (no server-side
        fallback endpoint) → INVALID_ARGUMENT when missing.
        """
        if not request.runtime_endpoint.strip():
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "runtime_endpoint is required (R4-b: no server fallback)",
            )
            return  # type: ignore[return-value]
        if request.max_tokens < 0:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "max_tokens must be >= 0 (0 = unset, the LLM backend decides)",
            )
            return  # type: ignore[return-value]

        svc = self._get_generate_svc()
        context_dicts, history_dicts, max_tokens = _to_dicts(request)

        try:
            result = await asyncio.to_thread(
                svc.generate,
                request.question,
                request.session_id,
                context_dicts,
                history_dicts,
                request.inference_service_name,
                max_tokens,
                request.runtime_endpoint,
                await _rpc_time_remaining(context),
            )
        except MissingRuntimeEndpoint as exc:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
            return  # type: ignore[return-value]
        except TimeoutError as exc:
            logger.warning("rag-engine Generate LLM timeout: %s", exc)
            await context.abort(grpc.StatusCode.DEADLINE_EXCEEDED, "LLM timed out")
            return  # type: ignore[return-value]
        except RuntimeError as exc:
            logger.warning("rag-engine Generate backend unavailable: %s", exc)
            await context.abort(grpc.StatusCode.UNAVAILABLE, str(exc))
            return  # type: ignore[return-value]
        except Exception as exc:
            logger.exception("rag-engine Generate failed")
            await context.abort(grpc.StatusCode.INTERNAL, str(exc))
            return  # type: ignore[return-value]

        return rag_pb.GenerateResponse(
            answer=result["answer"],
            input_tokens=result["input_tokens"],
            output_tokens=result["output_tokens"],
            session_id=result["session_id"],
            reasoning=result.get("reasoning", ""),
            finish_reason=result.get("finish_reason", ""),
        )

    # ── GenerateStream RPC (Plan §2.4) ─────────────────────────────────────

    async def GenerateStream(
        self,
        request: rag_pb.GenerateRequest,
        context: grpc.aio.ServicerContext,
    ) -> AsyncGenerator[rag_pb.GenerateToken, None]:
        """Streaming LLM generation (Plan §2.4).

        Yields token events then a final done event with usage. Uses
        ``stream_options={"include_usage": True}`` so the last chunk carries
        usage. Event sequence: token* → done.

        ``generate_stream`` is an async generator over the async openai HTTP
        stream and is awaited directly on the event loop (review PR#9
        复审 #4: cancellation interrupts a blocked upstream read).

        R4-b fail-fast: ``runtime_endpoint`` is mandatory (no server-side
        fallback endpoint) → INVALID_ARGUMENT when missing.
        """
        if not request.runtime_endpoint.strip():
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "runtime_endpoint is required (R4-b: no server fallback)",
            )
            return  # type: ignore[return-value]
        if request.max_tokens < 0:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "max_tokens must be >= 0 (0 = unset, the LLM backend decides)",
            )
            return  # type: ignore[return-value]

        svc = self._get_generate_svc()
        context_dicts, history_dicts, max_tokens = _to_dicts(request)

        # P4→复审#4: ``generate_stream`` is now an async generator over the
        # async openai HTTP stream, so it is awaited directly on the event
        # loop (no worker thread). RPC cancellation closes this handler
        # generator; ``aclosing`` forwards the close into the service
        # generator whose ``finally`` closes the upstream response — a
        # blocked upstream read is cancelled directly instead of continuing
        # in the background.
        try:
            async with aclosing(
                svc.generate_stream(
                    request.question,
                    request.session_id,
                    context_dicts,
                    history_dicts,
                    request.inference_service_name,
                    max_tokens,
                    request.runtime_endpoint,
                )
            ) as gen:
                async for token in gen:
                    yield rag_pb.GenerateToken(
                        content=token.get("content", ""),
                        done=token.get("done", False),
                        input_tokens=token.get("input_tokens", 0),
                        output_tokens=token.get("output_tokens", 0),
                        reasoning=token.get("reasoning", ""),
                        finish_reason=token.get("finish_reason", ""),
                    )
        except MissingRuntimeEndpoint as exc:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
            return  # type: ignore[return-value]
        except TimeoutError as exc:
            logger.warning("rag-engine GenerateStream LLM timeout: %s", exc)
            await context.abort(grpc.StatusCode.DEADLINE_EXCEEDED, "LLM timed out")
            return  # type: ignore[return-value]
        except RuntimeError as exc:
            logger.warning("rag-engine GenerateStream backend unavailable: %s", exc)
            await context.abort(grpc.StatusCode.UNAVAILABLE, str(exc))
            return  # type: ignore[return-value]
        except Exception as exc:
            logger.exception("rag-engine GenerateStream failed")
            await context.abort(grpc.StatusCode.INTERNAL, str(exc))
            return  # type: ignore[return-value]


# ── Parse RPC helpers (Plan §2.2) ────────────────────────────────────────────


def _safe_unlink(path: str) -> None:
    """Best-effort unlink that ignores Windows file-lock errors."""
    try:
        os.unlink(path)
    except OSError:
        pass


def _extract_image_bytes(
    file_path: str,
    file_type: str,
) -> list[_ImageChunk]:
    """Extract embedded image bytes from a document (Plan §2.2).

    Independent implementation — does NOT depend on parse_service's uploader.
    Returns ``[{"image_bytes", "image_format", "placeholder"}, ...]``.

    PDF: ``doc.extract_image(xref)`` (matches old _parse_pdf_lightweight).
    Office: python-docx / openpyxl / python-pptx dedicated APIs.
    MD: no embedded bytes — ``![alt](image://{object_id})`` references are
        stripped from text nodes by the Parse RPC and never resolved here
        (R3-A: objects are kb-owned, no Core Gateway download path).
    """
    images: list[_ImageChunk] = []
    ft = (file_type or "").lower()
    if ft == "pdf":
        import fitz  # PyMuPDF

        with fitz.open(file_path) as doc:
            for page in doc:
                for img_info in page.get_images(full=True):
                    xref = img_info[0]
                    try:
                        base_image = doc.extract_image(xref)
                        images.append({
                            "image_bytes": base_image["image"],
                            "image_format": base_image.get("ext", "png"),
                            "placeholder": "[图片](placeholder)",
                        })
                    except Exception:  # noqa: BLE001, S110 — skip unreadable
                        pass
    elif ft == "docx":
        import docx

        doc = docx.Document(file_path)
        for rel in doc.part.rels.values():
            if "image" in rel.reltype:
                try:
                    images.append({
                        "image_bytes": rel.target_part.blob,
                        "image_format": rel.target_part.partname.ext.lstrip(".") or "png",
                        "placeholder": "[图片](placeholder)",
                    })
                except Exception:  # noqa: BLE001, S110 — skip unreadable
                    pass
    elif ft == "xlsx":
        from openpyxl import load_workbook

        wb = load_workbook(file_path)
        for ws in wb.worksheets:
            for img in ws._images:
                try:
                    # P5: img._data() returns a BytesIO object, not bytes.
                    # Read the bytes from it. If it's already bytes, use as-is.
                    raw = img._data() if callable(img._data) else img._data
                    if hasattr(raw, "read"):
                        raw = raw.read()
                    images.append({
                        "image_bytes": raw,
                        "image_format": img.format or "png",
                        "placeholder": "[图片](placeholder)",
                    })
                except Exception:  # noqa: BLE001, S110 — skip unreadable
                    pass
        wb.close()
    elif ft == "pptx":
        from pptx import Presentation

        prs = Presentation(file_path)
        for slide in prs.slides:
            for shape in slide.shapes:
                if shape.shape_type == 13:  # MSO_SHAPE_TYPE.PICTURE
                    try:
                        image = shape.image
                        images.append({
                            "image_bytes": image.blob,
                            "image_format": image.ext.lstrip(".") or "png",
                            "placeholder": "[图片](placeholder)",
                        })
                    except Exception:  # noqa: BLE001, S110 — skip unreadable
                        pass
    return images


def _build_parse_chunks(
    parents: list[ParentChunk],
    children: list[ChildChunk],
    image_chunks: list[_ImageChunk],
) -> list[rag_pb.ParsedChunk]:
    """Assemble ParsedChunk list: parents + children + images (Plan §2.2).

    Summary (doc_summary) is NOT generated here — kb-service orchestrates it
    via Generate RPC. Child chunks carry ``parent_content`` +
    ``parent_chunk_id`` (for _return_parent_and_dedup dedup key + parent
    backfill).

    Args:
        parents: List of ``ParentChunk`` dataclass instances.
        children: List of ``ChildChunk`` dataclass instances.
        image_chunks: List of dicts with keys ``image_bytes``,
            ``image_format``, ``placeholder``.
    """
    chunks = []
    for p in parents:
        chunks.append(rag_pb.ParsedChunk(
            chunk_id=p.chunk_id,
            content=p.content,
            content_type=p.content_type,
            page_number=p.page_number or 0,
            parent_content="",
            parent_chunk_id="",
            chunk_type="parent",
            metadata_json=json.dumps(p.metadata, default=str),
        ))
    for c in children:
        chunks.append(rag_pb.ParsedChunk(
            chunk_id=c.chunk_id,
            content=c.content,
            content_type=c.content_type,
            page_number=c.page_number or 0,
            parent_content=c.parent_content or "",
            parent_chunk_id=c.parent_chunk_id or "",
            chunk_type="child",
            metadata_json=json.dumps(c.metadata, default=str),
        ))
    for img in image_chunks:
        chunks.append(rag_pb.ParsedChunk(
            chunk_id=str(uuid.uuid4()),
            content=img["placeholder"],
            content_type="image",
            page_number=0,
            parent_content="",
            parent_chunk_id="",
            chunk_type="image",
            metadata_json="{}",
            image_bytes=img["image_bytes"],
            image_format=img["image_format"],
        ))
    return chunks


class GrpcServer:
    """Manages the gRPC server lifecycle.

    The server runs on a background thread with its own ``grpc.aio`` event
    loop so it can coexist with FastAPI. ``start()`` is non-blocking;
    ``stop()`` gracefully drains via ``run_coroutine_threadsafe`` (#1).
    """

    def __init__(
        self,
        *,
        bind_addr: str | None = None,
        servicer: RagEngineServicer | None = None,
    ) -> None:
        self._bind_addr = bind_addr or str(getattr(settings, "grpc_bind_addr", DEFAULT_GRPC_BIND))
        self._servicer = servicer or RagEngineServicer()
        self._server: grpc.aio.Server | None = None
        self._thread: threading.Thread | None = None
        self._started = threading.Event()
        # #1: event loop owned by the background thread; stop() uses
        # run_coroutine_threadsafe to schedule stop() on the correct loop.
        self._loop: asyncio.AbstractEventLoop | None = None

    @property
    def bind_addr(self) -> str:
        return self._bind_addr

    @property
    def servicer(self) -> RagEngineServicer:
        return self._servicer

    def start(self) -> None:
        """Start the gRPC server on a background thread (non-blocking)."""
        if self._server is not None:
            return
        self._thread = threading.Thread(target=self._run, name="rag-grpc-server", daemon=True)
        self._thread.start()
        self._started.wait(timeout=10.0)

    def _run(self) -> None:
        # #1: capture this thread's event loop so stop() can schedule on it.
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self._loop = loop
        try:
            loop.run_until_complete(self._serve_async())
        finally:
            loop.close()
            self._loop = None

    async def _serve_async(self) -> None:
        self._server = grpc.aio.server()
        rag_grpc.add_RagEngineServicer_to_server(self._servicer, self._server)
        self._server.add_insecure_port(self._bind_addr)
        await self._server.start()
        self._started.set()
        logger.info("rag-engine gRPC server listening on %s", self._bind_addr)
        await self._server.wait_for_termination()

    def stop(self, grace: float = 5.0) -> None:
        """Stop the gRPC server gracefully.

        #1: Uses ``asyncio.run_coroutine_threadsafe`` to schedule
        ``server.stop()`` on the background thread's event loop (where the
        aio server was created), rather than the caller's loop.
        """
        if self._server is None:
            return
        loop = self._loop
        if loop is not None and not loop.is_closed():
            try:
                future = asyncio.run_coroutine_threadsafe(
                    self._server.stop(grace=grace), loop
                )
                # Wait for the stop coroutine to complete (bounded by grace).
                future.result(timeout=grace + 2)
            except Exception as exc:  # noqa: BLE001
                logger.warning("rag-engine gRPC server stop failed: %s", exc)
        if self._thread is not None:
            self._thread.join(timeout=grace + 2)
            self._thread = None
        # Release cached HTTP connection pools held by the servicer's lazily
        # created services (GenerateRPCService holds openai/httpx clients).
        try:
            self._servicer.close()
        except Exception:  # noqa: BLE001, S110 — best-effort close
            pass
        self._server = None
        self._loop = None


def serve(
    *,
    bind_addr: str | None = None,
    block: bool = True,
) -> GrpcServer:
    """Start a gRPC server (convenience entrypoint).

    Args:
        bind_addr: ``host:port`` to bind. Defaults to settings.grpc_bind_addr
            or ``[::]:50052``.
        block: When ``True`` blocks the calling thread until the server
            terminates (process entrypoint). When ``False`` starts in the
            background and returns the :class:`GrpcServer`.
    """
    # Bug B fix, layer 3: fail fast if the child chunk size exceeds the
    # embedding model's context limit — every child chunk is embedded as-is,
    # so a too-large CHILD_CHUNK_SIZE would make every document fail.
    # Local import (server.py already local-imports ChunkService in Parse)
    # to avoid an import cycle at module load time.
    from app.core.config import EMBED_MAX_SEQ_TOKENS, EMBED_SAFE_CHARS
    from app.services.chunk_service import CHARS_PER_TOKEN, CHILD_CHUNK_SIZE

    if CHILD_CHUNK_SIZE > EMBED_MAX_SEQ_TOKENS:
        raise RuntimeError(
            f"CHILD_CHUNK_SIZE ({CHILD_CHUNK_SIZE}) exceeds the embedding "
            f"model context limit EMBED_MAX_SEQ_TOKENS ({EMBED_MAX_SEQ_TOKENS}); "
            "reduce CHILD_CHUNK_SIZE or switch to a larger-context embedding model."
        )
    # The Embed RPC clamps every text to EMBED_SAFE_CHARS, so a child chunk
    # longer than that would be silently truncated before embedding while the
    # original text is what gets stored — vector/text drift. Keep in sync.
    max_child_chars = CHILD_CHUNK_SIZE * CHARS_PER_TOKEN
    if max_child_chars > EMBED_SAFE_CHARS:
        raise RuntimeError(
            f"CHILD_CHUNK_SIZE × CHARS_PER_TOKEN ({max_child_chars} chars) "
            f"exceeds EMBED_SAFE_CHARS ({EMBED_SAFE_CHARS}); every full-size "
            "child chunk would be truncated at the Embed boundary."
        )

    server = GrpcServer(bind_addr=bind_addr, servicer=RagEngineServicer())
    if block:
        # #14: unified path — reuse GrpcServer._serve_async instead of a
        # duplicate _serve_blocking function.
        asyncio.run(server._serve_async())
    else:
        server.start()
    return server


if __name__ == "__main__":  # pragma: no cover
    logging.basicConfig(level=logging.INFO)
    serve(block=True)
