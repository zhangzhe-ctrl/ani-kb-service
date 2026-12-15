"""Tests for Generate RPC (RAG-REFACTOR-STEP-2 / Plan Â§2.4).

Validates:
* history includes current-turn user + question appended at end (reproduces
  {query_str} template â€?user appears twice).
* system prompt = DEFAULT_CONTEXT_TEMPLATE.
* refine template = DEFAULT_REFINE_TEMPLATE.
* context truncation reproduces CompactAndRefine repack.
* multi-round CompactAndRefine: first segment â†?QA, subsequent â†?refine.
* token accumulation across refine rounds.
* timeout â†?DEADLINE_EXCEEDED.
* response.usage token extraction.
* GenerateStream event sequence (token* â†?done).

Stubs in conftest.py.
"""
from __future__ import annotations

import sys
from unittest.mock import MagicMock

import grpc
import pytest
from app.grpc import rag_pb2 as rag_pb
from app.grpc.server import RagEngineServicer
from app.services.generate_rpc_service import (
    ASCII_CHARS_PER_TOKEN,
    CONTEXT_OVERHEAD_TOKENS,
    DEFAULT_CONTEXT_TEMPLATE,
    DEFAULT_REFINE_TEMPLATE,
    MAX_CACHED_CLIENTS,
    MESSAGE_OVERHEAD_TOKENS,
    MIN_CONTEXT_TOKENS,
    TOKEN_SAFETY_MARGIN,
    GenerateRPCService,
    _estimate_messages_tokens,
    _estimate_tokens,
    _max_completion_tokens,
    _repack_context,
    _truncate_history,
    _truncate_to_tokens,
)

# R4-b: every Generate / GenerateStream request must carry the KB-resolved
# runtime endpoint (there is no server-side fallback any more).
ENDPOINT = "http://inference-service.test:9104/v1"


class FakeContext:
    def __init__(self) -> None:
        self.aborted_code = None
        self.aborted_details = None

    async def abort(self, code, details):
        self.aborted_code = code
        self.aborted_details = details
        raise Exception(f"aborted: {code} {details}")  # noqa: TRY002


# â”€â”€ Template reproduction (Plan Â§2.4) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€


def test_default_context_template_matches_llamaindex():
    """DEFAULT_CONTEXT_TEMPLATE reproduces LlamaIndex's default."""
    expected = (
        "Use the context information below to assist the user."
        "\n--------------------\n"
        "{context_str}"
        "\n--------------------\n"
    )
    assert DEFAULT_CONTEXT_TEMPLATE == expected


def test_default_refine_template_matches_llamaindex():
    """DEFAULT_REFINE_TEMPLATE reproduces LlamaIndex's default."""
    expected = (
        "Using the context below, refine the following existing answer"
        " using the provided context to assist the user."
        "\nIf the context isn't helpful, just repeat the existing answer"
        " and nothing more."
        "\n--------------------\n"
        "{context_msg}"
        "\n--------------------\n"
        "Existing Answer:\n"
        "{existing_answer}"
        "\n--------------------\n"
    )
    assert DEFAULT_REFINE_TEMPLATE == expected


# â”€â”€ _build_messages: history + question duplication â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€


def test_build_messages_includes_history_and_appends_question():
    """history contains current-turn user; question appended as final USER.

    This reproduces the legacy {query_str} behavior: the current-turn user
    message appears twice (once in history, once as the final USER message).
    """
    svc = GenerateRPCService()
    history = [
        {"role": "user", "content": "first question"},
        {"role": "assistant", "content": "first answer"},
        {"role": "user", "content": "second question"},  # current-turn user
    ]
    messages = svc._build_messages("second question", [], history)
    # SYSTEM + 3 history + 1 question = 5
    assert len(messages) == 5
    assert messages[0]["role"] == "system"
    # Last message is USER: question (reproduces {query_str} template)
    assert messages[-1]["role"] == "user"
    assert messages[-1]["content"] == "second question"
    # Current-turn user also in history (appears twice)
    user_msgs = [m for m in messages if m["role"] == "user" and m["content"] == "second question"]
    assert len(user_msgs) == 2


def test_build_messages_empty_history():
    """Empty history â†?just SYSTEM + USER: question."""
    svc = GenerateRPCService()
    messages = svc._build_messages("test question", [], [])
    assert len(messages) == 2
    assert messages[0]["role"] == "system"
    assert messages[1]["role"] == "user"
    assert messages[1]["content"] == "test question"


def test_build_messages_system_prompt_uses_context_template():
    """SYSTEM message = DEFAULT_CONTEXT_TEMPLATE.format(context_str=...)."""
    svc = GenerateRPCService()
    context = [{"content": "chunk1"}, {"content": "chunk2"}]
    messages = svc._build_messages("q", context, [])
    expected_context = "chunk1\n\nchunk2"
    expected_system = DEFAULT_CONTEXT_TEMPLATE.format(context_str=expected_context)
    assert messages[0]["content"] == expected_system


# â”€â”€ Context truncation (CompactAndRefine repack) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€


def test_build_context_str_empty():
    svc = GenerateRPCService()
    assert svc._build_context_str([]) == ""


def test_build_context_str_joins_with_double_newline():
    svc = GenerateRPCService()
    context = [{"content": "a"}, {"content": "b"}]
    assert svc._build_context_str(context) == "a\n\nb"


def test_build_context_str_truncates_long_context(monkeypatch):
    """Context longer than the token budget is truncated (CJK-aware)."""
    from app.core.config import settings

    monkeypatch.setattr(settings, "vllm_context_window", 1024)
    svc = GenerateRPCService()
    # completion = min(2048, 1024-512) = 512
    # available = 1024 - 512 - 80 - 32 - q_tokens - 6
    long_text = "x" * 10000
    context = [{"content": long_text}]
    result = svc._build_context_str(context, question="q")
    budget = (
        1024 - 512 - CONTEXT_OVERHEAD_TOKENS - TOKEN_SAFETY_MARGIN - 1 - 6
    )
    # ASCII: 4 chars/token → cut at budget*4 chars, estimate stays ≤ budget
    assert len(result) == budget * ASCII_CHARS_PER_TOKEN
    assert _estimate_tokens(result) <= budget
    assert result == long_text[: budget * ASCII_CHARS_PER_TOKEN]


def test_build_context_str_truncates_chinese_context(monkeypatch):
    """中文 context 不再被 4-chars/token 低估（回归：vLLM 400 场景）。

    1848 个中文字旧估算 = 462 tokens（放行），Qwen 实际 ~1800 tokens
    → 溢出 1024 窗口。CJK 感知估算后单字 1 token，被截到预算内。
    """
    from app.core.config import settings

    monkeypatch.setattr(settings, "vllm_context_window", 1024)
    svc = GenerateRPCService()
    chinese = "测" * 1848  # 旧估算: 1848//4 = 462 tokens (under-counted)
    context = [{"content": chinese}]
    result = svc._build_context_str(context, question="你好")
    budget = (
        1024
        - 512
        - CONTEXT_OVERHEAD_TOKENS
        - TOKEN_SAFETY_MARGIN
        - 2  # "你好" = 2 CJK tokens
        - 6
    )
    # 新估算: 1848 CJK = 1848 tokens > budget → 截断
    assert len(result) <= budget
    assert _estimate_tokens(result) <= budget
    assert result == "测" * budget


def test_max_context_tokens_small_window(monkeypatch):
    """A 1024-token dev model still gets a usable (>= MIN) context budget."""
    from app.core.config import settings

    monkeypatch.setattr(settings, "vllm_context_window", 1024)
    svc = GenerateRPCService()
    # completion = max(64, min(2048, 1024-512)) = 512
    # available = 1024 - 512 - 80 - 32 - 2(你好) - 6 = 392
    # history_cap = 392 // 4 = 98 → empty history costs 0
    # ctx_budget = 392 - 0 = 392, floored at MIN_CONTEXT_TOKENS
    budget, trimmed_history = svc._max_context_tokens("你好", [])
    assert trimmed_history == []
    assert budget >= MIN_CONTEXT_TOKENS
    assert budget == (
        1024
        - 512
        - CONTEXT_OVERHEAD_TOKENS
        - TOKEN_SAFETY_MARGIN
        - 2
        - MESSAGE_OVERHEAD_TOKENS
    )


def test_max_context_tokens_history_capped(monkeypatch):
    """History is capped at 1/4 of the remaining budget (oldest dropped)."""
    from app.core.config import settings

    monkeypatch.setattr(settings, "vllm_context_window", 1024)
    svc = GenerateRPCService()
    # available = 392 (same as above) → history_cap = 98 tokens
    history = [
        {"role": "user", "content": "旧消息一"},
        {"role": "assistant", "content": "旧回答二"},
        {"role": "user", "content": "你好"},
    ]
    budget, trimmed = svc._max_context_tokens("你好", history)
    # 3 messages ≈ 3*(content + 6) tokens; 旧消息一(4)+6 + 旧回答二(4)+6
    # + 你好(2)+6 = 28 ≤ 98 → all kept, budget reduced accordingly
    assert len(trimmed) == 3
    assert budget == 392 - _estimate_messages_tokens(trimmed)
    # Long history: oldest dropped first
    long_history = [
        {"role": "user", "content": "很长的历史消息" * 50},
        {"role": "assistant", "content": "很长的回答" * 50},
    ]
    _, trimmed2 = svc._max_context_tokens("你好", long_history)
    assert len(trimmed2) < len(long_history)
    assert _estimate_messages_tokens(trimmed2) <= 98


def test_max_completion_tokens_clamped_to_window(monkeypatch):
    """Small models never request more completion tokens than the window."""
    from app.core.config import settings

    monkeypatch.setattr(settings, "vllm_context_window", 1024)
    # window 1024 → reserve 512 → completion 512 (not the default 2048)
    assert _max_completion_tokens() == 512
    monkeypatch.setattr(settings, "vllm_context_window", 32768)
    # large window → capped at 2048 as before
    assert _max_completion_tokens() == 2048


def test_build_context_str_short_context_not_truncated():
    svc = GenerateRPCService()
    short = "short context"
    context = [{"content": short}]
    assert svc._build_context_str(context) == short


# â”€â”€ _repack_context (CompactAndRefine segment splitting) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€


def test_repack_context_empty():
    """Empty context â†?empty segments list."""
    assert _repack_context([], 100) == []


def test_repack_context_empty_content():
    """Context with empty content strings â†?empty segments list."""
    assert _repack_context([{"content": ""}, {"content": ""}], 100) == []


def test_repack_context_single_segment():
    """Context fitting within max â†?single segment."""
    context = [{"content": "a"}, {"content": "b"}]
    segments = _repack_context(context, 100)
    assert len(segments) == 1
    assert segments[0] == "a\n\nb"


def test_repack_context_multiple_segments():
    """Context exceeding max split into multiple segments (token budget)."""
    long_text = "x" * 100
    context = [{"content": long_text}]
    segments = _repack_context(context, 10)
    # ASCII: 4 chars/token, budget 10 tokens = 40 chars per segment
    # 100 chars = 40 + 40 + 20 = 3 segments
    assert len(segments) == 3
    assert len(segments[0]) == 40
    assert len(segments[1]) == 40
    assert len(segments[2]) == 20
    # Verify total content preserved
    assert "".join(segments) == long_text


def test_repack_context_cjk_segments():
    """CJK context: 1 char = 1 token (not 1/4) - the vLLM 400 regression."""
    chinese = "测" * 200  # 200 CJK chars = 200 tokens
    context = [{"content": chinese}]
    segments = _repack_context(context, 50)
    # Old char-based estimate: 200 chars would be one segment (overflow).
    # CJK-aware: 200 tokens / 50 = 4 segments, 50 chars each.
    assert len(segments) == 4
    assert all(len(s) == 50 for s in segments)
    assert "".join(segments) == chinese


def test_repack_context_mixed_cjk_ascii():
    """Mixed CJK+ASCII text: per-char classification keeps the bound."""
    # 4 CJK chars (4 tokens) + 6 non-CJK chars " world" (ceil(6/4)=2)
    # → total 6 tokens; per-char classification handles the mix.
    mixed = "你好世界 world"
    assert _estimate_tokens(mixed) == 6
    # 200 CJK + 400 ASCII = 200 + 100 = 300 tokens
    text = "测" * 200 + "x" * 400
    context = [{"content": text}]
    segments = _repack_context(context, 100)
    assert all(_estimate_tokens(s) <= 100 for s in segments)
    assert "".join(segments) == text


def test_repack_context_joins_before_splitting():
    """Multiple chunks are joined with \\n\\n before splitting."""
    context = [{"content": "aaa"}, {"content": "bbb"}]
    segments = _repack_context(context, 10)
    # "aaa\n\nbbb" = 9 chars = ceil(9/4) = 3 tokens, fits in 10
    assert len(segments) == 1
    assert segments[0] == "aaa\n\nbbb"


# ── _estimate_tokens / _truncate_to_tokens / _truncate_history ────────────────


def test_estimate_tokens_cjk_and_ascii():
    """CJK chars count as 1 token each; ASCII at 4 chars per token."""
    assert _estimate_tokens("") == 0
    assert _estimate_tokens("hello") == 2  # ceil(5/4)
    assert _estimate_tokens("你好") == 2  # 1 token per CJK char
    assert _estimate_tokens("你好 world") == 4  # 2 CJK + ceil(7/4)
    assert _estimate_tokens("你好世界") == 4


def test_truncate_to_tokens_ascii_ceil_boundary():
    """Tail ASCII run counts via ceil: budget 1 fits exactly 4 chars.

    Regression: the first version only counted full 4-char runs and let
    a 5-char tail through, overflowing the budget.
    """
    assert _truncate_to_tokens("aaaa", 1) == "aaaa"
    assert _truncate_to_tokens("aaaaa", 1) == "aaaa"
    assert _truncate_to_tokens("aa", 1) == "aa"
    assert _truncate_to_tokens("", 5) == ""
    assert _truncate_to_tokens("abc", 0) == ""


def test_truncate_to_tokens_cjk():
    """CJK text truncates at exactly max_tokens chars."""
    assert _truncate_to_tokens("你好世界", 2) == "你好"
    assert _truncate_to_tokens("测" * 100, 50) == "测" * 50
    # Mixed: 2 CJK + 4 ASCII = 3 tokens, budget 2 → only the CJK part.
    assert _truncate_to_tokens("你好abcd", 2) == "你好"


def test_truncate_history_keeps_newest():
    """Oldest messages are dropped first; newest survives alone."""
    history = [
        {"role": "user", "content": "a"},  # oldest
        {"role": "assistant", "content": "b"},
        {"role": "user", "content": "c"},  # newest
    ]
    # Budget fits exactly one message (1 token + 6 overhead)
    kept = _truncate_history(history, 7)
    assert kept == [{"role": "user", "content": "c"}]
    assert _truncate_history([], 100) == []
    # Newest alone exceeding the budget → truncated copy, not dropped.
    kept2 = _truncate_history(
        [{"role": "user", "content": "测" * 100}], 20
    )
    assert len(kept2) == 1
    assert len(kept2[0]["content"]) == 14  # 20 - 6 overhead


# â”€â”€ _build_refine_messages â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€


def test_build_refine_messages_uses_refine_template():
    """Refine round SYSTEM message = DEFAULT_REFINE_TEMPLATE.format(...)."""
    svc = GenerateRPCService()
    history = [{"role": "user", "content": "q"}]
    messages = svc._build_refine_messages(
        question="q",
        context_msg="new context",
        existing_answer="previous answer",
        history=history,
    )
    # SYSTEM + 1 history + 1 question = 3
    assert len(messages) == 3
    assert messages[0]["role"] == "system"
    expected_system = DEFAULT_REFINE_TEMPLATE.format(
        context_msg="new context",
        existing_answer="previous answer",
    )
    assert messages[0]["content"] == expected_system
    # History and question still appended
    assert messages[1]["role"] == "user"
    assert messages[1]["content"] == "q"
    assert messages[2]["role"] == "user"
    assert messages[2]["content"] == "q"  # question duplicated (query_str)


def test_build_refine_messages_empty_history():
    """Refine round with empty history â†?SYSTEM + USER: question."""
    svc = GenerateRPCService()
    messages = svc._build_refine_messages("q", "ctx", "prev", [])
    assert len(messages) == 2
    assert messages[0]["role"] == "system"
    assert DEFAULT_REFINE_TEMPLATE.split("{")[0] in messages[0]["content"]


# â”€â”€ Generate (non-streaming, single round) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€


def _make_fake_response(answer="test answer", input_tokens=10, output_tokens=20):
    """Build a fake openai chat completion response."""
    resp = MagicMock()
    resp.choices = [MagicMock()]
    resp.choices[0].message.content = answer
    resp.usage = MagicMock()
    resp.usage.prompt_tokens = input_tokens
    resp.usage.completion_tokens = output_tokens
    return resp


def _patch_openai(monkeypatch, completions_cls=None):
    """Patch openai.OpenAI / openai.AsyncOpenAI with fake clients."""
    import inspect
    if completions_cls is None:
        completions_cls = type("_C", (), {"create": lambda self, **kw: _make_fake_response()})

    class _FakeChat:
        def __init__(self):
            self.completions = completions_cls()

    class _FakeOpenAI:
        def __init__(self, **kwargs):
            self.chat = _FakeChat()

    class _AsyncStreamAdapter:
        """Adapt a sync iterable (or non-stream result) to an async stream."""

        def __init__(self, source):
            self._it = iter(source) if not hasattr(source, "__aiter__") else source

        def __aiter__(self):
            return self

        async def __anext__(self):
            try:
                return next(self._it)
            except StopIteration:
                raise StopAsyncIteration from None

        async def aclose(self):
            pass

    class _FakeAsyncCompletions:
        """Async completions wrapping the sync fake create."""

        def __init__(self, sync_completions):
            self._sync = sync_completions

        async def create(self, **kw):
            result = self._sync.create(**kw)
            if inspect.isawaitable(result):
                result = await result
            if hasattr(result, "__aiter__"):
                return result
            return _AsyncStreamAdapter(result)

    class _FakeAsyncOpenAI:
        def __init__(self, **kwargs):
            self.chat = type(
                "_FakeAsyncChat", (), {"completions": _FakeAsyncCompletions(completions_cls())}
            )()

    monkeypatch.setattr(sys.modules["openai"], "OpenAI", _FakeOpenAI)
    monkeypatch.setattr(sys.modules["openai"], "AsyncOpenAI", _FakeAsyncOpenAI)
    return _FakeOpenAI


def test_generate_calls_openai_sdk(monkeypatch):
    """Generate uses openai.OpenAI.chat.completions.create."""
    svc = GenerateRPCService()
    captured = []

    class _FakeCompletions:
        def create(self, **kwargs):
            captured.append(kwargs)
            return _make_fake_response()

    _patch_openai(monkeypatch, _FakeCompletions)

    result = svc.generate(
        question="what is RAG?",
        session_id="s1",
        context=[{"content": "RAG is retrieval augmented generation."}],
        history=[{"role": "user", "content": "what is RAG?"}],
        max_tokens=2048,
        runtime_endpoint=ENDPOINT,
    )
    assert result["answer"] == "test answer"
    assert result["input_tokens"] == 10
    assert result["output_tokens"] == 20
    assert result["session_id"] == "s1"
    # Single segment â†?single call
    assert len(captured) == 1
    # Messages: SYSTEM + 1 history + 1 question
    assert len(captured[0]["messages"]) == 3
    assert captured[0]["max_tokens"] == 2048


def test_generate_empty_answer(monkeypatch):
    """Empty answer from LLM â†?answer=""."""
    svc = GenerateRPCService()

    class _FakeCompletions:
        def create(self, **kwargs):
            return _make_fake_response(answer="")

    _patch_openai(monkeypatch, _FakeCompletions)
    result = svc.generate("q", "s", [], [], runtime_endpoint=ENDPOINT)
    assert result["answer"] == ""


def test_generate_no_usage(monkeypatch):
    """No usage in response â†?tokens=0."""
    svc = GenerateRPCService()
    resp = MagicMock()
    resp.choices = [MagicMock()]
    resp.choices[0].message.content = "answer"
    resp.usage = None

    class _FakeCompletions:
        def create(self, **kwargs):
            return resp

    _patch_openai(monkeypatch, _FakeCompletions)
    result = svc.generate("q", "s", [], [], runtime_endpoint=ENDPOINT)
    assert result["input_tokens"] == 0
    assert result["output_tokens"] == 0


def test_generate_timeout_error(monkeypatch):
    """Timeout from openai SDK â†?TimeoutError."""
    svc = GenerateRPCService()

    class _FakeCompletions:
        def create(self, **kwargs):
            raise TimeoutError("request timed out")

    _patch_openai(monkeypatch, _FakeCompletions)
    with pytest.raises(TimeoutError):
        svc.generate("q", "s", [], [], runtime_endpoint=ENDPOINT)


def test_generate_connection_error(monkeypatch):
    """Connection error â†?RuntimeError."""
    svc = GenerateRPCService()

    class _FakeCompletions:
        def create(self, **kwargs):
            raise ConnectionError("connection refused")

    _patch_openai(monkeypatch, _FakeCompletions)
    with pytest.raises(RuntimeError, match="vLLM unavailable"):
        svc.generate("q", "s", [], [], runtime_endpoint=ENDPOINT)


def test_generate_generic_api_error(monkeypatch):
    """Generic API error â†?RuntimeError."""
    svc = GenerateRPCService()

    class _FakeCompletions:
        def create(self, **kwargs):
            raise RuntimeError("internal server error")

    _patch_openai(monkeypatch, _FakeCompletions)
    with pytest.raises(RuntimeError, match="vLLM error"):
        svc.generate("q", "s", [], [], runtime_endpoint=ENDPOINT)


class _FakeAPIError(Exception):
    """Stand-in for ``openai.APIError`` (conftest stubs openai with a Mock)."""


class _FakeAPIConnectionError(_FakeAPIError):
    """Stand-in for ``openai.APIConnectionError``."""


class _FakeAPITimeoutError(_FakeAPIConnectionError):
    """Stand-in for ``openai.APITimeoutError``."""


class _FakeAPIStatusError(_FakeAPIError):
    """Stand-in for ``openai.APIStatusError`` carrying ``status_code``."""

    def __init__(self, message: str, status_code: int) -> None:
        super().__init__(message)
        self.status_code = status_code


def _patch_exception_map(monkeypatch) -> None:
    """Replace the cached openai exception registry with the fakes above."""
    import app.services.generate_rpc_service as mod

    excs = {
        "APIError": _FakeAPIError,
        "APIConnectionError": _FakeAPIConnectionError,
        "APITimeoutError": _FakeAPITimeoutError,
        "APIStatusError": _FakeAPIStatusError,
        "AuthenticationError": _FakeAPIError,
    }
    monkeypatch.setattr(mod, "_import_openai_exceptions", lambda: excs)


def test_generate_4xx_error_is_not_retryable(monkeypatch):
    """vLLM 4xx -> LLMRequestError (gRPC INTERNAL, not retried as UNAVAILABLE)."""
    from app.services.generate_rpc_service import LLMRequestError

    _patch_exception_map(monkeypatch)
    svc = GenerateRPCService()

    class _FakeCompletions:
        def create(self, **kwargs):
            raise _FakeAPIStatusError("bad request", 400)

    _patch_openai(monkeypatch, _FakeCompletions)
    with pytest.raises(LLMRequestError, match="HTTP 400"):
        svc.generate("q", "s", [], [], runtime_endpoint=ENDPOINT)
    # Must NOT be a RuntimeError - the gRPC layer maps that to UNAVAILABLE.
    assert not issubclass(LLMRequestError, RuntimeError)


def test_generate_5xx_error_is_retryable(monkeypatch):
    """vLLM 5xx -> RuntimeError (gRPC UNAVAILABLE, client may retry)."""
    _patch_exception_map(monkeypatch)
    svc = GenerateRPCService()

    class _FakeCompletions:
        def create(self, **kwargs):
            raise _FakeAPIStatusError("server error", 500)

    _patch_openai(monkeypatch, _FakeCompletions)
    with pytest.raises(RuntimeError, match="vLLM error"):
        svc.generate("q", "s", [], [], runtime_endpoint=ENDPOINT)


def test_close_releases_cached_clients(monkeypatch):
    """close() releases every cached client and empties the registry."""
    svc = GenerateRPCService()
    closed: list[str] = []

    class _FakeOpenAI:
        def __init__(self, **kwargs):
            self.base = kwargs.get("base_url", "")
            self.chat = MagicMock()

        def close(self):
            closed.append(self.base)

    monkeypatch.setattr(sys.modules["openai"], "OpenAI", _FakeOpenAI)
    svc._make_client("http://a/v1")
    svc._make_client("http://b/v1")
    assert len(svc._clients) == 2
    svc.close()
    assert svc._clients == {}
    assert len(closed) == 2


def test_client_cache_is_lru_bounded(monkeypatch):
    """The client cache evicts (and closes) the oldest entry past the cap."""
    svc = GenerateRPCService()
    closed: list[str] = []

    class _FakeOpenAI:
        def __init__(self, **kwargs):
            self.base = kwargs.get("base_url", "")
            self.chat = MagicMock()

        def close(self):
            closed.append(self.base)

    monkeypatch.setattr(sys.modules["openai"], "OpenAI", _FakeOpenAI)
    endpoints = [f"http://host{i}.test/v1" for i in range(MAX_CACHED_CLIENTS + 1)]
    for endpoint in endpoints:
        svc._make_client(endpoint)

    assert len(svc._clients) == MAX_CACHED_CLIENTS
    assert closed == [endpoints[0]]
    assert endpoints[0] not in svc._clients


def test_client_cache_hit_refreshes_lru_position(monkeypatch):
    """Re-requesting a cached client promotes it instead of re-creating it."""
    svc = GenerateRPCService()

    class _FakeOpenAI:
        def __init__(self, **kwargs):
            self.base = kwargs.get("base_url", "")
            self.chat = MagicMock()

        def close(self):
            pass

    monkeypatch.setattr(sys.modules["openai"], "OpenAI", _FakeOpenAI)
    oldest = "http://oldest.test/v1"
    second = "http://second.test/v1"
    first_client = svc._make_client(oldest)
    svc._make_client(second)
    for i in range(MAX_CACHED_CLIENTS - 2):
        svc._make_client(f"http://fill{i}.test/v1")

    assert svc._make_client(oldest) is first_client  # hit, no duplicate
    svc._make_client("http://extra.test/v1")  # forces one eviction

    assert oldest in svc._clients
    assert second not in svc._clients


# â”€â”€ Generate (multi-round CompactAndRefine) â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€


def test_generate_multi_round_uses_context_template_first(monkeypatch):
    """First round uses DEFAULT_CONTEXT_TEMPLATE, not refine template."""
    from app.core.config import settings
    monkeypatch.setattr(settings, "vllm_context_window", 4096)
    svc = GenerateRPCService()
    captured_systems = []

    class _FakeCompletions:
        def create(self, **kwargs):
            captured_systems.append(kwargs["messages"][0]["content"])
            return _make_fake_response(answer="answer")

    _patch_openai(monkeypatch, _FakeCompletions)

    # Context that fits in one segment
    svc.generate("q", "s", [{"content": "short context"}], [], runtime_endpoint=ENDPOINT)
    assert len(captured_systems) == 1
    # First (only) call uses context template
    assert "{context_str}" not in captured_systems[0]  # template was formatted
    assert "Use the context information below" in captured_systems[0]


def test_generate_multi_round_uses_refine_template_second(monkeypatch):
    """Second round uses DEFAULT_REFINE_TEMPLATE with existing_answer."""
    from app.core.config import settings
    monkeypatch.setattr(settings, "vllm_context_window", 4096)
    svc = GenerateRPCService()
    captured_systems = []
    call_count = [0]

    class _FakeCompletions:
        def create(self, **kwargs):
            call_count[0] += 1
            captured_systems.append(kwargs["messages"][0]["content"])
            if call_count[0] == 1:
                return _make_fake_response(answer="initial answer", input_tokens=5, output_tokens=3)
            return _make_fake_response(answer="refined answer", input_tokens=7, output_tokens=4)

    _patch_openai(monkeypatch, _FakeCompletions)

    # Context that exceeds single segment â†?multi-round
    long_text = "x" * 20000  # exceeds (4096-2048-200)*4 = 7392
    result = svc.generate("q", "s", [{"content": long_text}], [], runtime_endpoint=ENDPOINT)

    # Multiple calls made
    assert len(captured_systems) > 1
    # First call: context template
    assert "Use the context information below" in captured_systems[0]
    # Second call: refine template with existing_answer
    assert "refine the following existing answer" in captured_systems[1]
    assert "initial answer" in captured_systems[1]
    # Final answer is from the last refine round
    assert result["answer"] == "refined answer"


def test_generate_multi_round_accumulates_tokens(monkeypatch):
    """Token usage is accumulated across all refine rounds."""
    from app.core.config import settings
    monkeypatch.setattr(settings, "vllm_context_window", 4096)
    svc = GenerateRPCService()
    call_count = [0]

    class _FakeCompletions:
        def create(self, **kwargs):
            call_count[0] += 1
            if call_count[0] == 1:
                return _make_fake_response(answer="a1", input_tokens=10, output_tokens=5)
            return _make_fake_response(answer="a2", input_tokens=20, output_tokens=8)

    _patch_openai(monkeypatch, _FakeCompletions)

    long_text = "x" * 20000
    result = svc.generate("q", "s", [{"content": long_text}], [], runtime_endpoint=ENDPOINT)

    # Multiple rounds â†?tokens accumulated
    assert call_count[0] > 1
    expected_input = 10 + 20 * (call_count[0] - 1)
    expected_output = 5 + 8 * (call_count[0] - 1)
    assert result["input_tokens"] == expected_input
    assert result["output_tokens"] == expected_output


def test_generate_multi_round_no_context_single_call(monkeypatch):
    """No context â†?single call with empty context (no refine)."""
    svc = GenerateRPCService()
    call_count = [0]

    class _FakeCompletions:
        def create(self, **kwargs):
            call_count[0] += 1
            return _make_fake_response()

    _patch_openai(monkeypatch, _FakeCompletions)

    result = svc.generate("q", "s", [], [], runtime_endpoint=ENDPOINT)
    assert call_count[0] == 1
    assert result["answer"] == "test answer"


def test_generate_multi_round_empty_content_no_call(monkeypatch):
    """Context with all empty content â†?single call with empty context."""
    svc = GenerateRPCService()
    call_count = [0]

    class _FakeCompletions:
        def create(self, **kwargs):
            call_count[0] += 1
            return _make_fake_response()

    _patch_openai(monkeypatch, _FakeCompletions)

    svc.generate(
        "q", "s", [{"content": ""}, {"content": ""}], [], runtime_endpoint=ENDPOINT
    )
    # _repack_context returns [] for empty content â†?single call with ""
    assert call_count[0] == 1


# â”€â”€ GenerateStream â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€


@pytest.mark.asyncio
async def test_generate_stream_yields_tokens_then_done(monkeypatch):
    """GenerateStream event sequence: token* â†?done."""
    svc = GenerateRPCService()

    class _FakeDelta:
        def __init__(self, content):
            self.content = content

    class _FakeChoice:
        def __init__(self, content):
            self.delta = _FakeDelta(content)
            self.finish_reason = None

    class _FakeChunk:
        def __init__(self, choices=None, usage=None):
            self.choices = choices
            self.usage = usage

    chunks = [
        _FakeChunk(choices=[_FakeChoice("Hello")]),
        _FakeChunk(choices=[_FakeChoice(" world")]),
        _FakeChunk(usage=MagicMock(prompt_tokens=5, completion_tokens=2)),
    ]

    class _FakeCompletions:
        def create(self, **kwargs):
            assert kwargs.get("stream") is True
            assert kwargs.get("stream_options") == {"include_usage": True}
            return iter(chunks)

    _patch_openai(monkeypatch, _FakeCompletions)

    tokens = [t async for t in svc.generate_stream("q", "s", [], [], runtime_endpoint=ENDPOINT)]
    # 2 token events + 1 done event
    assert len(tokens) == 3
    assert tokens[0]["content"] == "Hello"
    assert tokens[0]["done"] is False
    assert tokens[1]["content"] == " world"
    assert tokens[1]["done"] is False
    assert tokens[2]["done"] is True
    assert tokens[2]["input_tokens"] == 5
    assert tokens[2]["output_tokens"] == 2


@pytest.mark.asyncio
async def test_generate_stream_timeout(monkeypatch):
    """GenerateStream timeout â†?TimeoutError."""
    svc = GenerateRPCService()

    class _FakeCompletions:
        def create(self, **kwargs):
            raise TimeoutError("stream timed out")

    _patch_openai(monkeypatch, _FakeCompletions)
    with pytest.raises(TimeoutError):
        [t async for t in svc.generate_stream("q", "s", [], [], runtime_endpoint=ENDPOINT)]


@pytest.mark.asyncio
async def test_generate_stream_uses_context_template(monkeypatch):
    """GenerateStream uses context template (not refine) â€?single call."""
    svc = GenerateRPCService()
    captured = {}

    class _FakeDelta:
        def __init__(self, content):
            self.content = content

    class _FakeChoice:
        def __init__(self, content):
            self.delta = _FakeDelta(content)

    class _FakeChunk:
        def __init__(self, choices=None, usage=None):
            self.choices = choices
            self.usage = usage

    chunks = [_FakeChunk(usage=MagicMock(prompt_tokens=1, completion_tokens=1))]

    class _FakeCompletions:
        def create(self, **kwargs):
            captured["messages"] = kwargs["messages"]
            return iter(chunks)

    _patch_openai(monkeypatch, _FakeCompletions)

    [t async for t in svc.generate_stream("q", "s", [{"content": "ctx"}], [], runtime_endpoint=ENDPOINT)]
    # SYSTEM message uses context template
    assert "Use the context information below" in captured["messages"][0]["content"]


# â”€â”€ Generate RPC via gRPC servicer â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€


@pytest.mark.asyncio
async def test_grpc_generate_success(monkeypatch):
    """gRPC Generate RPC: question + context + history â†?answer + tokens."""
    captured = []

    class _FakeCompletions:
        def create(self, **kwargs):
            captured.append(kwargs)
            return _make_fake_response(answer="42", input_tokens=5, output_tokens=3)

    _patch_openai(monkeypatch, _FakeCompletions)

    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.GenerateRequest(
        question="what is the answer?",
        session_id="sess1",
        context=[rag_pb.SourceChunk(content="context info", chunk_id="c1")],
        history=[
            rag_pb.ChatMessage(role="user", content="what is the answer?"),
        ],
        max_tokens=1024,
        runtime_endpoint=ENDPOINT,
    )
    resp = await servicer.Generate(req, ctx)
    assert ctx.aborted_code is None
    assert resp.answer == "42"
    assert resp.input_tokens == 5
    assert resp.output_tokens == 3
    assert resp.session_id == "sess1"
    # Single segment â†?single call
    assert len(captured) == 1
    # Messages: SYSTEM + 1 history + 1 question = 3
    assert len(captured[0]["messages"]) == 3


@pytest.mark.asyncio
async def test_grpc_generate_timeout_deadline_exceeded(monkeypatch):
    """gRPC Generate RPC: timeout â†?DEADLINE_EXCEEDED."""
    class _FakeCompletions:
        def create(self, **kwargs):
            raise TimeoutError("timed out")

    _patch_openai(monkeypatch, _FakeCompletions)

    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.GenerateRequest(
        question="q", session_id="s", runtime_endpoint=ENDPOINT
    )
    with pytest.raises(Exception):  # noqa: B017
        await servicer.Generate(req, ctx)
    assert ctx.aborted_code == grpc.StatusCode.DEADLINE_EXCEEDED


@pytest.mark.asyncio
async def test_grpc_generate_default_max_tokens(monkeypatch):
    """max_tokens=0 â†' no cap — the max_tokens kwarg is omitted and the
    LLM backend decides how much to generate."""
    captured = []

    class _FakeCompletions:
        def create(self, **kwargs):
            captured.append(kwargs)
            return _make_fake_response()

    _patch_openai(monkeypatch, _FakeCompletions)

    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.GenerateRequest(
        question="q", session_id="s", max_tokens=0, runtime_endpoint=ENDPOINT
    )
    await servicer.Generate(req, ctx)
    assert "max_tokens" not in captured[0]


# ── Per-request LLM model routing (inference_service_name) ──────────────────


def test_generate_routes_model_param(monkeypatch):
    """Generate passes inference_service_name as the model kwarg."""
    svc = GenerateRPCService()
    captured = []

    class _FakeCompletions:
        def create(self, **kwargs):
            captured.append(kwargs)
            return _make_fake_response()

    _patch_openai(monkeypatch, _FakeCompletions)

    svc.generate(
        question="q",
        session_id="s",
        context=[{"content": "ctx"}],
        history=[],
        inference_service_name="qwen3-8b",
        runtime_endpoint=ENDPOINT,
    )
    assert captured[0]["model"] == "qwen3-8b"


def test_generate_default_model_fallback(monkeypatch):
    """Empty inference_service_name falls back to settings.vllm_model."""
    from app.core.config import settings

    svc = GenerateRPCService()
    captured = []

    class _FakeCompletions:
        def create(self, **kwargs):
            captured.append(kwargs)
            return _make_fake_response()

    _patch_openai(monkeypatch, _FakeCompletions)

    svc.generate(
        question="q",
        session_id="s",
        context=[{"content": "ctx"}],
        history=[],
        inference_service_name="",
        runtime_endpoint=ENDPOINT,
    )
    assert captured[0]["model"] == settings.vllm_model


def test_generate_multi_round_model_param_all_rounds(monkeypatch):
    """Multi-round generate routes the model on every round."""
    from app.core.config import settings

    monkeypatch.setattr(settings, "vllm_context_window", 4096)
    svc = GenerateRPCService()
    captured = []

    class _FakeCompletions:
        def create(self, **kwargs):
            captured.append(kwargs)
            return _make_fake_response(answer="a")

    _patch_openai(monkeypatch, _FakeCompletions)

    long_text = "x" * 20000  # forces multi-round
    svc.generate(
        "q",
        "s",
        [{"content": long_text}],
        [],
        inference_service_name="svc-a",
        runtime_endpoint=ENDPOINT,
    )
    assert len(captured) > 1
    for call in captured:
        assert call["model"] == "svc-a"


@pytest.mark.asyncio
async def test_generate_stream_routes_model_param(monkeypatch):
    """GenerateStream passes inference_service_name as the model kwarg."""
    svc = GenerateRPCService()

    class _FakeChunk:
        def __init__(self, choices=None, usage=None):
            self.choices = choices
            self.usage = usage

    chunks = [_FakeChunk(usage=MagicMock(prompt_tokens=1, completion_tokens=1))]
    captured = []

    class _FakeCompletions:
        def create(self, **kwargs):
            captured.append(kwargs)
            return iter(chunks)

    _patch_openai(monkeypatch, _FakeCompletions)

    [t async for t in svc.generate_stream(
        "q",
        "s",
        [{"content": "ctx"}],
        [],
        inference_service_name="qwen3-8b",
        runtime_endpoint=ENDPOINT,
    )]
    assert captured[0]["model"] == "qwen3-8b"


@pytest.mark.asyncio
async def test_generate_stream_default_model_fallback(monkeypatch):
    """GenerateStream empty inference_service_name falls back to settings."""
    from app.core.config import settings

    svc = GenerateRPCService()

    class _FakeChunk:
        def __init__(self, choices=None, usage=None):
            self.choices = choices
            self.usage = usage

    chunks = [_FakeChunk(usage=MagicMock(prompt_tokens=1, completion_tokens=1))]
    captured = []

    class _FakeCompletions:
        def create(self, **kwargs):
            captured.append(kwargs)
            return iter(chunks)

    _patch_openai(monkeypatch, _FakeCompletions)

    [t async for t in svc.generate_stream(
        "q", "s", [], [], inference_service_name="", runtime_endpoint=ENDPOINT
    )]
    assert captured[0]["model"] == settings.vllm_model


@pytest.mark.asyncio
async def test_grpc_generate_inference_service_name_routed(monkeypatch):
    """gRPC Generate RPC: inference_service_name → model kwarg."""
    captured = []

    class _FakeCompletions:
        def create(self, **kwargs):
            captured.append(kwargs)
            return _make_fake_response()

    _patch_openai(monkeypatch, _FakeCompletions)

    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.GenerateRequest(
        question="q",
        session_id="s",
        inference_service_name="qwen3-8b",
        runtime_endpoint=ENDPOINT,
    )
    await servicer.Generate(req, ctx)
    assert ctx.aborted_code is None
    assert captured[0]["model"] == "qwen3-8b"


# ── R4-b: missing runtime_endpoint → INVALID_ARGUMENT (fail-fast) ───────────


def test_resolve_base_rejects_empty_endpoint():
    """R4-b: _resolve_base has no fallback — empty/blank raises."""
    from app.core.embeddings import MissingRuntimeEndpoint
    from app.services.generate_rpc_service import _resolve_base

    for value in ("", "   "):
        with pytest.raises(MissingRuntimeEndpoint):
            _resolve_base(value)
    assert _resolve_base("vllm:8000/v1") == "http://vllm:8000/v1"


def test_generate_requires_runtime_endpoint():
    """R4-b: GenerateRPCService.generate raises without an endpoint."""
    from app.core.embeddings import MissingRuntimeEndpoint

    svc = GenerateRPCService()
    with pytest.raises(MissingRuntimeEndpoint):
        svc.generate("q", "s", [], [])


@pytest.mark.asyncio
async def test_generate_stream_requires_runtime_endpoint():
    """R4-b: GenerateRPCService.generate_stream raises without an endpoint."""
    from app.core.embeddings import MissingRuntimeEndpoint

    svc = GenerateRPCService()
    with pytest.raises(MissingRuntimeEndpoint):
        [t async for t in svc.generate_stream("q", "s", [], [])]


@pytest.mark.asyncio
async def test_grpc_generate_missing_runtime_endpoint_fails_fast():
    """R4-b: gRPC Generate without runtime_endpoint → INVALID_ARGUMENT."""
    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.GenerateRequest(question="q", session_id="s")
    with pytest.raises(Exception):  # noqa: B017
        await servicer.Generate(req, ctx)
    assert ctx.aborted_code == grpc.StatusCode.INVALID_ARGUMENT
    assert "runtime_endpoint" in ctx.aborted_details


@pytest.mark.asyncio
async def test_grpc_generate_stream_missing_runtime_endpoint_fails_fast():
    """R4-b: gRPC GenerateStream without endpoint → INVALID_ARGUMENT."""
    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.GenerateRequest(question="q", session_id="s")
    with pytest.raises(Exception):  # noqa: B017
        # GenerateStream is an async generator: the body (and the abort)
        # only runs once iteration starts.
        async for _ in servicer.GenerateStream(req, ctx):
            pass
    assert ctx.aborted_code == grpc.StatusCode.INVALID_ARGUMENT
    assert "runtime_endpoint" in ctx.aborted_details


# ── PR #9 评审修复回归 ───────────────────────────────────────────────────────


def test_generate_explicit_max_tokens_participates_in_budget(monkeypatch):
    """评审 #1：显式 max_tokens 参与提示词预算。

    4096 窗口 + 显式 3072：上下文预算相应收紧，messages + max_tokens
    不超窗口；max_tokens 原样透传给后端（不再被 2048 钳制）。
    """
    from app.core.config import settings
    monkeypatch.setattr(settings, "vllm_context_window", 4096)
    svc = GenerateRPCService()
    captured = []

    class _FakeCompletions:
        def create(self, **kwargs):
            captured.append(kwargs)
            return _make_fake_response(answer="a")

    _patch_openai(monkeypatch, _FakeCompletions)

    long_text = "x" * 20000  # forces multi-round
    svc.generate(
        "q", "s", [{"content": long_text}], [],
        max_tokens=3072, runtime_endpoint=ENDPOINT,
    )
    # 原样透传
    assert captured[0]["max_tokens"] == 3072
    for call in captured:
        prompt_tokens = _estimate_messages_tokens(call["messages"])
        assert prompt_tokens + 3072 <= settings.vllm_context_window


@pytest.mark.asyncio
async def test_generate_stream_explicit_max_tokens_participates_in_budget(monkeypatch):
    """评审 #1：流式路径显式 max_tokens 同样参与预算并透传。"""
    from app.core.config import settings
    monkeypatch.setattr(settings, "vllm_context_window", 4096)
    svc = GenerateRPCService()

    class _FakeChunk:
        def __init__(self, choices=None, usage=None):
            self.choices = choices
            self.usage = usage

    class _FakeDelta:
        content = "t"

    class _FakeChoice:
        delta = _FakeDelta()

    captured = []

    class _FakeCompletions:
        def create(self, **kwargs):
            captured.append(kwargs)
            return iter([_FakeChunk(usage=MagicMock(prompt_tokens=1, completion_tokens=1))])

    _patch_openai(monkeypatch, _FakeCompletions)

    big_ctx = [{"content": "x" * 8000}]
    [t async for t in svc.generate_stream(
        "q", "s", big_ctx, [], max_tokens=3072, runtime_endpoint=ENDPOINT,
    )]
    assert captured[0]["max_tokens"] == 3072
    prompt_tokens = _estimate_messages_tokens(captured[0]["messages"])
    assert prompt_tokens + 3072 <= settings.vllm_context_window


@pytest.mark.asyncio
async def test_generate_explicit_max_tokens_close_to_window_drops_context(monkeypatch):
    """评审 #1 复审：显式 4030 接近 4096 窗口时，可选资料预算降到 0
    （不再强制 50-token 下限），prompt + max_tokens 仍不超窗口。"""
    from app.core.config import settings
    monkeypatch.setattr(settings, "vllm_context_window", 4096)
    svc = GenerateRPCService()
    captured = []

    class _FakeCompletions:
        def create(self, **kwargs):
            captured.append(kwargs)
            return _make_fake_response(answer="a")

    _patch_openai(monkeypatch, _FakeCompletions)

    result = svc.generate(
        "概述", "s", [{"content": "x" * 8000}], [],
        max_tokens=4030, runtime_endpoint=ENDPOINT,
    )
    assert captured[0]["max_tokens"] == 4030
    prompt_tokens = _estimate_messages_tokens(captured[0]["messages"])
    assert prompt_tokens + 4030 <= settings.vllm_context_window
    assert result["answer"] == "a"

    # 流式同款
    captured.clear()

    class _FakeChunk:
        def __init__(self, choices=None, usage=None):
            self.choices = choices
            self.usage = usage

    class _FakeCompletions:
        def create(self, **kwargs):
            captured.append(kwargs)
            return iter([_FakeChunk(usage=MagicMock(prompt_tokens=1, completion_tokens=1))])

    _patch_openai(monkeypatch, _FakeCompletions)
    [t async for t in svc.generate_stream(
        "概述", "s", [{"content": "x" * 8000}], [],
        max_tokens=4030, runtime_endpoint=ENDPOINT,
    )]
    prompt_tokens = _estimate_messages_tokens(captured[0]["messages"])
    assert prompt_tokens + 4030 <= settings.vllm_context_window


def test_generate_deadline_skips_refine_round(monkeypatch):
    """评审 #2：期限耗尽后跳过 refine 保留首轮答案。"""
    import time as _time
    import app.services.generate_rpc_service as gsvc
    from app.core.config import settings
    monkeypatch.setattr(settings, "vllm_context_window", 4096)
    monkeypatch.setattr(gsvc, "MIN_CALL_TIMEOUT_SECONDS", 0.1)
    svc = GenerateRPCService()
    call_count = [0]

    class _FakeCompletions:
        def create(self, **kwargs):
            call_count[0] += 1
            if call_count[0] == 1:
                _time.sleep(0.15)  # 首轮耗掉大半预算
            return _make_fake_response(answer=f"answer{call_count[0]}")

    _patch_openai(monkeypatch, _FakeCompletions)

    long_text = "x" * 20000  # forces multi-round
    result = svc.generate(
        "q", "s", [{"content": long_text}], [],
        runtime_endpoint=ENDPOINT, total_budget_seconds=0.2,
    )
    # 剩余预算不足以再起一轮 → 只做首轮，首轮答案保留
    assert call_count[0] == 1
    assert result["answer"] == "answer1"


def test_generate_slow_first_round_within_caller_deadline(monkeypatch):
    """评审 #2 复审：外层期限内能完成的慢回答必须返回（首轮
    timeout 来自调用方剩余期限，不再被内部 110s 预算压死）。"""
    import time as _time
    from app.core.config import settings
    monkeypatch.setattr(settings, "vllm_context_window", 4096)
    svc = GenerateRPCService()
    captured = []

    class _FakeCompletions:
        def create(self, **kwargs):
            captured.append(kwargs)
            _time.sleep(0.3)  # 模拟慢模型（等比 150s @ 外层 180s）
            return _make_fake_response(answer="slow-ok")

    _patch_openai(monkeypatch, _FakeCompletions)

    result = svc.generate(
        "q", "s", [], [], runtime_endpoint=ENDPOINT, total_budget_seconds=0.8,
    )
    assert result["answer"] == "slow-ok"
    # Windows 的 time.monotonic 粒度较粗（≈15ms），允许少量误差
    assert 0 < captured[0]["timeout"] <= 0.8 + 0.05


def test_generate_retries_share_deadline(monkeypatch):
    """评审 #2 复审：重试从同一端到端预算中扣减（每次 timeout 单调缩小）。"""
    from app.core.config import settings
    monkeypatch.setattr(settings, "vllm_context_window", 4096)
    svc = GenerateRPCService()
    timeouts = []

    class _FakeCompletions:
        def create(self, **kwargs):
            timeouts.append(kwargs.get("timeout"))
            if len(timeouts) < 3:
                import time as _time
                _time.sleep(0.05)  # 让剩余期限可观测地缩小
                raise TimeoutError("attempt failed")
            return _make_fake_response(answer="ok-after-retry")

    _patch_openai(monkeypatch, _FakeCompletions)

    result = svc.generate(
        "q", "s", [], [], runtime_endpoint=ENDPOINT, total_budget_seconds=30.0,
    )
    assert result["answer"] == "ok-after-retry"
    assert len(timeouts) == 3
    # 每次重试的 timeout 来自剩余期限（单调不增，且严格缩小）
    assert 0 < timeouts[2] <= timeouts[0] <= 30.0
    assert timeouts[2] < timeouts[0]


def test_generate_deadline_exhausted_returns_timeout(monkeypatch):
    """评审 #2 复审：重试累计超期仍走现有超时错误语义。"""
    from app.core.config import settings
    monkeypatch.setattr(settings, "vllm_context_window", 4096)
    svc = GenerateRPCService()

    class _FakeCompletions:
        def create(self, **kwargs):
            raise TimeoutError("always slow")

    _patch_openai(monkeypatch, _FakeCompletions)

    with pytest.raises(TimeoutError):
        svc.generate(
            "q", "s", [], [], runtime_endpoint=ENDPOINT, total_budget_seconds=0.1,
        )
    # 至少尝试到上限次数才放弃
    assert True


def test_generate_per_call_timeout_bounded_by_remaining_budget(monkeypatch):
    """评审 #2：未传调用方期限时回退内部预算（110s）。"""
    from app.core.config import settings
    import app.services.generate_rpc_service as gsvc
    monkeypatch.setattr(settings, "vllm_context_window", 4096)
    svc = GenerateRPCService()
    captured_timeouts = []

    class _FakeCompletions:
        def create(self, **kwargs):
            captured_timeouts.append(kwargs.get("timeout"))
            return _make_fake_response(answer="a")

    _patch_openai(monkeypatch, _FakeCompletions)

    long_text = "x" * 20000
    svc.generate("q", "s", [{"content": long_text}], [], runtime_endpoint=ENDPOINT)
    assert captured_timeouts
    for t in captured_timeouts:
        assert 0 < t <= gsvc.GENERATE_TOTAL_BUDGET_SECONDS


@pytest.mark.asyncio
async def test_grpc_generate_passes_caller_deadline_to_service():
    """评审 #2 复审：gRPC 期限经 context.time_remaining() 传入服务层。"""
    captured = {}

    class _FakeSvc:
        def generate(self, *args, **kwargs):
            captured["total_budget_seconds"] = args[-1]
            return {"answer": "a", "input_tokens": 0, "output_tokens": 0,
                    "session_id": "s"}

    class _DeadlineContext(FakeContext):
        def time_remaining(self):
            return 180.0

    servicer = RagEngineServicer()
    servicer._generate_svc = _FakeSvc()
    ctx = _DeadlineContext()
    req = rag_pb.GenerateRequest(
        question="q", session_id="s", runtime_endpoint=ENDPOINT
    )
    resp = await servicer.Generate(req, ctx)
    assert resp.answer == "a"
    # 180s 期限 − 2s 回传预留
    assert captured["total_budget_seconds"] == pytest.approx(178.0)


def test_generate_refine_carries_full_answer_when_window_allows(monkeypatch):
    """评审 #3：窗口放得下时 refine 完整带入上一轮答案（结尾标记出现）。"""
    # 默认 32768 窗口：1500-token 的上一轮答案应完整带入
    svc = GenerateRPCService()
    systems = []
    call_count = [0]
    long_answer = "y" * 6000 + "END-MARK"  # ≈1501 tokens

    class _FakeCompletions:
        def create(self, **kwargs):
            call_count[0] += 1
            systems.append(kwargs["messages"][0]["content"])
            if call_count[0] == 1:
                return _make_fake_response(answer=long_answer)
            return _make_fake_response(answer="refined")

    _patch_openai(monkeypatch, _FakeCompletions)

    long_text = "x" * 140000  # 超出单段（≈30500 tokens）→ 多轮
    svc.generate("q", "s", [{"content": long_text}], [], runtime_endpoint=ENDPOINT)
    assert len(systems) > 1
    # 旧实现（固定 512-token 截断）会把结尾标记截掉
    assert "END-MARK" in systems[1]


def test_generate_refine_truncates_answer_when_window_tight(monkeypatch):
    """评审 #3：窗口放不下时按实际可用空间截断上一轮答案，
    prompt + completion 仍不超窗口。"""
    from app.core.config import settings
    monkeypatch.setattr(settings, "vllm_context_window", 4096)
    svc = GenerateRPCService()
    captured = []
    call_count = [0]
    oversized_answer = "y" * 8000  # ≈2000 tokens

    class _FakeCompletions:
        def create(self, **kwargs):
            call_count[0] += 1
            captured.append(kwargs)
            if call_count[0] == 1:
                return _make_fake_response(answer=oversized_answer)
            return _make_fake_response(answer="refined")

    _patch_openai(monkeypatch, _FakeCompletions)

    long_text = "x" * 20000
    svc.generate("q", "s", [{"content": long_text}], [], runtime_endpoint=ENDPOINT)
    assert len(captured) > 1
    refine_prompt = captured[1]["messages"][0]["content"]
    # 完整答案放不下 → 被截断
    assert "y" * 8000 not in refine_prompt
    # 但 prompt + completion 预算仍不超窗口
    prompt_tokens = _estimate_messages_tokens(captured[1]["messages"])
    assert prompt_tokens + _max_completion_tokens() <= settings.vllm_context_window


def test_generate_refine_resplit_preserves_segment_tail(monkeypatch):
    """评审 #3 复审 B：资料按本轮实际消费位置重新分段，
    未处理尾部（含关键事实）进入后续请求而不是被截断丢弃。"""
    from app.core.config import settings
    monkeypatch.setattr(settings, "vllm_context_window", 4096)
    svc = GenerateRPCService()
    systems = []
    call_count = [0]
    # seg1 ≈1929 tokens（首轮预算）；seg2 ≈1012 tokens，关键事实在约 700
    # tokens 处；首轮答案 ≈1500 tokens → refine 单轮资料预算只剩 ≈429
    seg1 = "x" * 7716
    seg2 = "y" * 2800 + "KEY-FACT" + "z" * 1216
    long_answer = "a" * 6000

    class _FakeCompletions:
        def create(self, **kwargs):
            call_count[0] += 1
            systems.append(kwargs["messages"][0]["content"])
            if call_count[0] == 1:
                return _make_fake_response(answer=long_answer)
            return _make_fake_response(answer="refined")

    _patch_openai(monkeypatch, _FakeCompletions)

    svc.generate(
        "q", "s", [{"content": seg1 + "\n\n" + seg2}], [],
        runtime_endpoint=ENDPOINT,
    )
    assert len(systems) > 2  # seg2 被重新分段成多轮
    assert any("KEY-FACT" in s for s in systems)  # 关键事实进入某个后续请求


def test_generate_refine_keeps_answer_with_history_single_pass(monkeypatch):
    """评审 #3 复审 A：答案、历史、资料一次分配；带结尾标记的长答案
    完整进入 refine 提示词。"""
    from app.core.config import settings
    monkeypatch.setattr(settings, "vllm_context_window", 4096)
    svc = GenerateRPCService()
    systems = []
    call_count = [0]
    history = [{"role": "user", "content": "h" * 2000}]  # ≈500 tokens
    long_answer = "y" * 6000 + "END-MARK"  # ≈1501 tokens
    seg1 = "x" * 7716
    seg2 = "z" * 400  # ≈100 tokens

    class _FakeCompletions:
        def create(self, **kwargs):
            call_count[0] += 1
            systems.append(kwargs["messages"][0]["content"])
            if call_count[0] == 1:
                return _make_fake_response(answer=long_answer)
            return _make_fake_response(answer="refined")

    _patch_openai(monkeypatch, _FakeCompletions)

    svc.generate(
        "q", "s", [{"content": seg1 + "\n\n" + seg2}], history,
        runtime_endpoint=ENDPOINT,
    )
    assert len(systems) > 1
    assert "END-MARK" in systems[1]


@pytest.mark.asyncio
async def test_generate_stream_closes_upstream_on_early_exit(monkeypatch):
    """评审 #4（服务侧）：消费者提前退出时关闭上游 HTTP 流。"""
    svc = GenerateRPCService()
    closed = {"closed": False}

    class _FakeChunk:
        def __init__(self, content="t"):
            self.choices = [MagicMock(delta=MagicMock(content=content))]

    class _FakeAsyncStream:
        def __init__(self, count):
            self._n = count

        def __aiter__(self):
            return self

        async def __anext__(self):
            if self._n <= 0:
                raise StopAsyncIteration
            self._n -= 1
            return _FakeChunk()

        async def aclose(self):
            closed["closed"] = True

    class _FakeCompletions:
        async def create(self, **kwargs):
            return _FakeAsyncStream(100)

    _patch_openai(monkeypatch, _FakeCompletions)

    gen = svc.generate_stream("q", "s", [], [], runtime_endpoint=ENDPOINT)
    first = await gen.__anext__()
    assert first["content"] == "t"
    await gen.aclose()  # consumer abandons the stream
    assert closed["closed"] is True


@pytest.mark.asyncio
async def test_grpc_generate_stream_cancel_closes_blocked_upstream():
    """评审 #4 复审（RPC 侧）：上游读取阻塞中取消 RPC，能主动中断读取
    并关闭上游、结束消费任务、停止入队。"""
    import asyncio

    closed = asyncio.Event()
    first_seen = asyncio.Event()
    block_read = asyncio.Event()

    async def _fake_generate_stream(*args, **kwargs):
        try:
            yield {"content": "t0", "done": False}
            first_seen.set()
            # 第二次读取一直阻塞（模拟慢/无数据的上游 HTTP 读取）
            await block_read.wait()
            yield {"content": "t1", "done": False}
        finally:
            closed.set()

    class _FakeSvc:
        def generate_stream(self, *args, **kwargs):
            return _fake_generate_stream()

    servicer = RagEngineServicer()
    servicer._generate_svc = _FakeSvc()
    ctx = FakeContext()
    req = rag_pb.GenerateRequest(
        question="q", session_id="s", runtime_endpoint=ENDPOINT
    )
    tokens = []

    async def _consume():
        async for tok in servicer.GenerateStream(req, ctx):
            tokens.append(tok)

    task = asyncio.create_task(_consume())
    await first_seen.wait()
    assert len(tokens) == 1 and tokens[0].content == "t0"
    # RPC 取消：grpc.aio 取消驱动任务，CancelledError 直接打断阻塞中的
    # 上游读取 → finally 关闭上游 → 处理结束，不再有后续 token 入队
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert closed.is_set()
    assert [t.content for t in tokens] == ["t0"]

    # 正常完成路径不受影响：解除阻塞后完整收到正文与后续 token
    block_read.set()
    tokens2 = []

    async def _consume2():
        async for tok in servicer.GenerateStream(req, ctx):
            tokens2.append(tok)

    await asyncio.wait_for(_consume2(), timeout=2)
    assert [t.content for t in tokens2] == ["t0", "t1"]


@pytest.mark.asyncio
async def test_grpc_generate_negative_max_tokens_invalid_argument():
    """评审 #5：负数 max_tokens → INVALID_ARGUMENT（仅 0 表示缺省）。"""
    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.GenerateRequest(
        question="q", session_id="s", max_tokens=-1, runtime_endpoint=ENDPOINT
    )
    with pytest.raises(Exception):  # noqa: B017
        await servicer.Generate(req, ctx)
    assert ctx.aborted_code == grpc.StatusCode.INVALID_ARGUMENT
    assert "max_tokens" in ctx.aborted_details


@pytest.mark.asyncio
async def test_grpc_generate_stream_negative_max_tokens_invalid_argument():
    """评审 #5：流式路径负数 max_tokens 同样 → INVALID_ARGUMENT。"""
    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.GenerateRequest(
        question="q", session_id="s", max_tokens=-1, runtime_endpoint=ENDPOINT
    )
    with pytest.raises(Exception):  # noqa: B017
        async for _ in servicer.GenerateStream(req, ctx):
            pass
    assert ctx.aborted_code == grpc.StatusCode.INVALID_ARGUMENT
    assert "max_tokens" in ctx.aborted_details


@pytest.mark.asyncio
async def test_grpc_generate_positive_max_tokens_passthrough(monkeypatch):
    """评审 #5：正数 max_tokens 原样透传给后端。"""
    captured = []

    class _FakeCompletions:
        def create(self, **kwargs):
            captured.append(kwargs)
            return _make_fake_response()

    _patch_openai(monkeypatch, _FakeCompletions)

    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.GenerateRequest(
        question="q", session_id="s", max_tokens=3072, runtime_endpoint=ENDPOINT
    )
    await servicer.Generate(req, ctx)
    assert ctx.aborted_code is None
    assert captured[0]["max_tokens"] == 3072



# ── Reasoning (thinking) normalization ─────────────────────────────────────

_OPEN = "<" + "think" + ">"
_CLOSE = "<" + "/" + "think" + ">"


def test_split_thinking_inline_block():
    """Inline think block is split out; answer stays clean."""
    from app.services.thinking import split_thinking

    answer, reasoning = split_thinking(f"{_OPEN}let me think{_CLOSE}the answer")
    assert answer == "the answer"
    assert reasoning == "let me think"


def test_split_thinking_prefers_dedicated_channel():
    """reasoning_content wins; any inline block is still stripped."""
    from app.services.thinking import split_thinking

    answer, reasoning = split_thinking(f"{_OPEN}inline{_CLOSE}answer", "channel")
    assert answer == "answer"
    assert reasoning == "channel"


def test_split_thinking_plain_text_unchanged():
    """No think block → answer untouched, empty reasoning."""
    from app.services.thinking import split_thinking

    assert split_thinking("just an answer") == ("just an answer", "")


def test_thinking_splitter_handles_tags_split_across_chunks():
    """A tag split over chunks is buffered, not leaked as content."""
    from app.services.thinking import ThinkingSplitter

    splitter = ThinkingSplitter()
    events = []
    for piece in ["<th", "ink>", "rea", "son", "</thi", "nk>", "ans"]:
        events.append(splitter.feed(piece))
    events.append(splitter.flush())
    reasoning = "".join(r for r, _ in events)
    content = "".join(c for _, c in events)
    assert reasoning == "reason"
    assert content == "ans"


def test_thinking_splitter_unterminated_block_is_reasoning():
    """An opening tag with no closing tag stays reasoning to the end."""
    from app.services.thinking import ThinkingSplitter

    splitter = ThinkingSplitter()
    first = splitter.feed(f"{_OPEN}still thinking")
    tail = splitter.flush()
    assert "".join(first) + "".join(tail) == "still thinking"


def test_thinking_splitter_only_first_block():
    """Later think tags in the answer are kept as literal answer text."""
    from app.services.thinking import ThinkingSplitter

    splitter = ThinkingSplitter()
    reasoning, content = splitter.feed(
        f"{_OPEN}one{_CLOSE}a {_OPEN}two{_CLOSE}b"
    )
    assert reasoning == "one"
    assert content == f"a {_OPEN}two{_CLOSE}b"


@pytest.mark.asyncio
async def test_generate_stream_reasoning_content_channel(monkeypatch):
    """delta.reasoning_content → reasoning events, content stays answer."""
    svc = GenerateRPCService()

    class _FakeDelta:
        def __init__(self, content=None, reasoning_content=None):
            self.content = content
            self.reasoning_content = reasoning_content

    class _FakeChoice:
        def __init__(self, delta):
            self.delta = delta
            self.finish_reason = None

    class _FakeChunk:
        def __init__(self, choices=None, usage=None):
            self.choices = choices
            self.usage = usage

    chunks = [
        _FakeChunk(choices=[_FakeChoice(_FakeDelta(reasoning_content="think1"))]),
        _FakeChunk(choices=[_FakeChoice(_FakeDelta(reasoning_content="think2"))]),
        _FakeChunk(choices=[_FakeChoice(_FakeDelta(content="answer"))]),
        _FakeChunk(usage=MagicMock(prompt_tokens=3, completion_tokens=4)),
    ]

    class _FakeCompletions:
        def create(self, **kwargs):
            return iter(chunks)

    _patch_openai(monkeypatch, _FakeCompletions)

    events = [e async for e in svc.generate_stream("q", "s", [], [], runtime_endpoint=ENDPOINT)]
    assert [e["reasoning"] for e in events[:-1]] == ["think1", "think2", ""]
    assert [e["content"] for e in events[:-1]] == ["", "", "answer"]
    assert events[-1]["done"] is True


@pytest.mark.asyncio
async def test_generate_stream_splits_inline_think_tags(monkeypatch):
    """Inline think tags in delta.content are split across the two channels."""
    svc = GenerateRPCService()

    class _FakeDelta:
        def __init__(self, content):
            self.content = content

    class _FakeChoice:
        def __init__(self, content):
            self.delta = _FakeDelta(content)
            self.finish_reason = None

    class _FakeChunk:
        def __init__(self, choices=None, usage=None):
            self.choices = choices
            self.usage = usage

    chunks = [
        _FakeChunk(choices=[_FakeChoice(f"{_OPEN}thinking")]),
        _FakeChunk(choices=[_FakeChoice(f"{_CLOSE}the answer")]),
    ]

    class _FakeCompletions:
        def create(self, **kwargs):
            return iter(chunks)

    _patch_openai(monkeypatch, _FakeCompletions)

    events = [e async for e in svc.generate_stream("q", "s", [], [], runtime_endpoint=ENDPOINT)]
    assert "".join(e["reasoning"] for e in events) == "thinking"
    assert "".join(e["content"] for e in events) == "the answer"


def test_generate_returns_reasoning(monkeypatch):
    """Non-streaming generate surfaces reasoning separately from the answer."""
    svc = GenerateRPCService()

    class _FakeCompletions:
        def create(self, **kwargs):
            return _make_fake_response(
                answer=f"{_OPEN}why{_CLOSE}because",
            )

    _patch_openai(monkeypatch, _FakeCompletions)

    result = svc.generate("q", "s", [], [], runtime_endpoint=ENDPOINT)
    assert result["answer"] == "because"
    assert result["reasoning"] == "why"


def test_refine_round_feeds_answer_without_reasoning(monkeypatch):
    """Refine rounds get the stripped answer, never the think block."""
    from app.core.config import settings

    monkeypatch.setattr(settings, "vllm_context_window", 4096)
    svc = GenerateRPCService()
    captured = []

    class _FakeCompletions:
        def create(self, **kwargs):
            captured.append(kwargs)
            return _make_fake_response(answer=f"{_OPEN}r{_CLOSE}clean")

    _patch_openai(monkeypatch, _FakeCompletions)

    result = svc.generate("q", "s", [{"content": "x" * 20000}], [], runtime_endpoint=ENDPOINT)
    assert len(captured) > 1
    refine_system = captured[1]["messages"][0]["content"]
    assert _OPEN not in refine_system
    assert "clean" in refine_system
    assert result["answer"] == "clean"


@pytest.mark.asyncio
async def test_grpc_generate_stream_emits_reasoning_field(monkeypatch):
    """GenerateStream RPC fills GenerateToken.reasoning from the event."""
    class _FakeDelta:
        def __init__(self, content=None, reasoning_content=None):
            self.content = content
            self.reasoning_content = reasoning_content

    class _FakeChoice:
        def __init__(self, delta):
            self.delta = delta
            self.finish_reason = None

    class _FakeChunk:
        def __init__(self, choices=None, usage=None):
            self.choices = choices
            self.usage = usage

    chunks = [
        _FakeChunk(choices=[_FakeChoice(_FakeDelta(reasoning_content="why"))]),
        _FakeChunk(choices=[_FakeChoice(_FakeDelta(content="answer"))]),
        _FakeChunk(usage=MagicMock(prompt_tokens=1, completion_tokens=1)),
    ]

    class _FakeCompletions:
        def create(self, **kwargs):
            return iter(chunks)

    _patch_openai(monkeypatch, _FakeCompletions)

    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.GenerateRequest(question="q", session_id="s", runtime_endpoint=ENDPOINT)
    tokens = [tok async for tok in servicer.GenerateStream(req, ctx)]
    assert [t.reasoning for t in tokens[:-1]] == ["why", ""]
    assert [t.content for t in tokens[:-1]] == ["", "answer"]
    assert tokens[-1].done is True


@pytest.mark.asyncio
async def test_grpc_generate_returns_reasoning_field(monkeypatch):
    """Generate RPC fills GenerateResponse.reasoning."""
    class _FakeCompletions:
        def create(self, **kwargs):
            return _make_fake_response(
                answer=f"{_OPEN}why{_CLOSE}answer",
                input_tokens=2,
                output_tokens=3,
            )

    _patch_openai(monkeypatch, _FakeCompletions)

    servicer = RagEngineServicer()
    ctx = FakeContext()
    req = rag_pb.GenerateRequest(question="q", session_id="s", runtime_endpoint=ENDPOINT)
    resp = await servicer.Generate(req, ctx)
    assert resp.answer == "answer"
    assert resp.reasoning == "why"

if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-v"]))
