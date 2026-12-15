"""Reasoning (thinking) normalization for OpenAI-compatible LLM responses.

Two upstream shapes are unified into one contract — "reasoning text" and
"answer text" are always separated:

1. **Dedicated channel** (DeepSeek-R1, Qwen3 with vLLM ``--reasoning-parser``):
   ``delta.reasoning_content`` / ``message.reasoning_content`` carries the
   thinking text, ``content`` carries the answer.
2. **Inline tags** (some models): the thinking text is embedded in ``content``
   between `` thinking`` and ``</think>``.

``ThinkingSplitter`` handles the streaming case: tags may be split across
chunks (``"<th"`` + ``"ink>"``), so it buffers at most one partial tag and
reports ``(reasoning_delta, content_delta)`` per feed. Only the first
`` thinking`` block is treated as reasoning; later tags stay in the answer.
An unterminated block (models that only emit the opening tag) is reported as
reasoning by :meth:`ThinkingSplitter.flush`.

``split_thinking`` handles the non-streaming case with the same rules.
"""
from __future__ import annotations

# Built by concatenation so the literals are unambiguous.
THINK_OPEN = "<" + "think" + ">"
THINK_CLOSE = "<" + "/" + "think" + ">"


def reasoning_field(message: object) -> str:
    """Read the reasoning text off an OpenAI message/delta object.

    Upstream field names vary by backend: OpenAI/DeepSeek-style
    ``reasoning_content``, and vLLM ``--reasoning-parser`` which emits
    ``reasoning``. Both are accepted.

    Args:
        message: ``ChatCompletionMessage`` or ``ChoiceDelta``.

    Returns:
        The reasoning text, or ``""`` when the model has no dedicated
        reasoning channel (or the attribute is not a string).
    """
    for name in ("reasoning_content", "reasoning"):
        value = getattr(message, name, None)
        if isinstance(value, str):
            return value
    return ""


def _partial_tag_suffix(text: str, tag: str) -> str:
    """Return the longest suffix of ``text`` that is a proper prefix of ``tag``.

    That suffix is held back instead of being emitted, because the next chunk
    may complete the tag.
    """
    for n in range(min(len(tag) - 1, len(text)), 0, -1):
        if text.endswith(tag[:n]):
            return text[-n:]
    return ""


class ThinkingSplitter:
    """Incrementally split streamed text into reasoning and answer parts."""

    def __init__(self) -> None:
        """Initialize with an empty buffer, outside any think block."""
        self._buf = ""
        self._in_think = False
        self._seen_think = False

    @property
    def in_think(self) -> bool:
        """Whether the splitter is currently inside a think block."""
        return self._in_think

    def feed(self, text: str) -> tuple[str, str]:
        """Consume one streamed chunk.

        Args:
            text: Raw ``delta.content`` of this chunk.

        Returns:
            ``(reasoning_delta, content_delta)``; either may be empty.
        """
        if not text:
            return "", ""
        self._buf += text
        reasoning: list[str] = []
        content: list[str] = []
        while self._buf:
            if self._in_think:
                idx = self._buf.find(THINK_CLOSE)
                if idx >= 0:
                    reasoning.append(self._buf[:idx])
                    self._buf = self._buf[idx + len(THINK_CLOSE):]
                    self._in_think = False
                    continue
                hold = _partial_tag_suffix(self._buf, THINK_CLOSE)
                reasoning.append(self._buf[: len(self._buf) - len(hold)])
                self._buf = hold
                break
            if self._seen_think:
                # Only the first think block is reasoning.
                content.append(self._buf)
                self._buf = ""
                break
            idx = self._buf.find(THINK_OPEN)
            if idx >= 0:
                content.append(self._buf[:idx])
                self._buf = self._buf[idx + len(THINK_OPEN):]
                self._in_think = True
                self._seen_think = True
                continue
            hold = _partial_tag_suffix(self._buf, THINK_OPEN)
            content.append(self._buf[: len(self._buf) - len(hold)])
            self._buf = hold
            break
        return "".join(reasoning), "".join(content)

    def flush(self) -> tuple[str, str]:
        """Emit whatever is still buffered (call once when the stream ends).

        Returns:
            ``(reasoning_delta, content_delta)``; a dangling partial tag or an
            unterminated think block is emitted here rather than dropped.
        """
        rest, self._buf = self._buf, ""
        if not rest:
            return "", ""
        return (rest, "") if self._in_think else ("", rest)


def split_thinking(content: str, reasoning: str = "") -> tuple[str, str]:
    """Split a complete (non-streaming) message into ``(answer, reasoning)``.

    Args:
        content: ``message.content`` of the completion.
        reasoning: ``message.reasoning_content`` when the model exposes a
            dedicated reasoning channel; it takes priority and any inline
            ``<think>`` block in ``content`` is still removed from the answer.

    Returns:
        ``(answer, reasoning)`` — ``answer`` never contains the think block.
    """
    splitter = ThinkingSplitter()
    inline_reasoning, content_part = splitter.feed(content or "")
    tail_reasoning, tail_answer = splitter.flush()
    answer = content_part + tail_answer
    if reasoning:
        return answer, reasoning
    return answer, inline_reasoning + tail_reasoning
