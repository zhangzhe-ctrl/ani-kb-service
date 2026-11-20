"""rag-engine configuration (ADR 0001 §二-R4 / RAG-SPLIT-P1C issue-004).

R4 (配置脱钩): the service loads its own ``rag-engine/.env``, anchored by
absolute path, instead of the ANI monorepo shared root ``.env``. Embedding
keys use the rag-dedicated ``RAG_EMBEDDING_*`` naming with ``AliasChoices``
so the legacy shared key stays readable.

R4-b (fail-fast): there is NO server-side inference fallback. Every Embed /
Generate / GenerateStream call must carry the KB owner's per-request
``runtime_endpoint``; a missing endpoint is rejected with
``INVALID_ARGUMENT`` at the gRPC boundary. The interim embedding machine
``http://10.10.20.197:8006/v1`` is decommissioned, so ``embedding_api_base``
defaults to an empty string and is never used as a fallback (ADR 盘点 #5).
"""
from pathlib import Path

from pydantic import AliasChoices, Field
from pydantic_settings import BaseSettings, SettingsConfigDict

# Embedding model context limits — module-level constants (not Settings
# fields: they are model-intrinsic hard limits, not deployment knobs).
# The embedding endpoint (OpenAI-compatible /v1/embeddings) exposes no
# max_seq_tokens field, so the limit is hard-coded per the current model
# (bge-small: 512 tokens). When the model changes, update these together.
# EMBED_MAX_SEQ_TOKENS: hard token limit of the embedding model.
EMBED_MAX_SEQ_TOKENS = 512
# EMBED_SAFE_CHARS: single-choke-point char cap applied to every text at the
# Embed RPC entry (Bug B fix, layer 2). Must be >= the longest child chunk
# produced by chunk_service (CHILD_CHUNK_SIZE=256 tokens × CHARS_PER_TOKEN=2),
# otherwise every full-size child chunk would be silently truncated at the
# Embed boundary and the stored text would no longer match its vector.
# 512 chars ≈ 512 tokens in the CJK worst case (1 char = 1 token), which is
# exactly EMBED_MAX_SEQ_TOKENS; the startup check in ``server.serve`` keeps
# the three constants mutually consistent. Also covers kb-service
# SUMMARY_SAFE_CHARS=460 (the summary budget stays under this cap).
EMBED_SAFE_CHARS = 512

# rag-engine 自有 .env（本服务仓库根 `rag-engine/`）。绝对路径锚定，CWD
# 无关；文件不存在时 pydantic-settings 静默跳过（仅走 os.environ）。
_RAG_ENV_FILE = Path(__file__).resolve().parents[2] / ".env"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=_RAG_ENV_FILE,
        env_file_encoding="utf-8",
        # Shared environments may carry keys this service does not use.
        extra="ignore",
    )

    # Embedding model served by the KB owner's inference service (OpenAI
    # compatible /v1/embeddings). ``embedding_model`` is only the fallback
    # model name used when ``EmbedRequest.model`` is empty — the endpoint
    # always comes from the request (R4-b fail-fast). SiliconFlow requires
    # the full prefixed name ("BAAI/bge-m3"); the bare "bge-m3" alias is NOT
    # recognised. RAG_EMBEDDING_MODEL is the rag-dedicated key; the legacy
    # shared EMBEDDING_MODEL stays readable via AliasChoices.
    embedding_model: str = Field(
        default="BAAI/bge-m3",
        validation_alias=AliasChoices("RAG_EMBEDDING_MODEL", "EMBEDDING_MODEL"),
    )
    # Embedding API key (sensitive: K8s Secret injected in production).
    # Empty means no auth — the OpenAI SDK sends "EMPTY" as a placeholder.
    embedding_api_key: str = ""
    # DEPRECATED / unused (R4-b): the embedding endpoint always comes from
    # ``EmbedRequest.runtime_endpoint``; an empty value is rejected with
    # INVALID_ARGUMENT instead of falling back to a server-side base. The
    # decommissioned interim machine ``10.10.20.197:8006`` was the old
    # default and is cleared (ADR 盘点 #5). Kept only so an existing
    # deployment env carrying the key does not look like a live knob.
    embedding_api_base: str = ""

    # LLM served by the KB owner's inference service (OpenAI-compatible
    # /v1/chat/completions). ``vllm_model`` is only the fallback model name
    # used when ``GenerateRequest.inference_service_name`` is empty — the
    # endpoint always comes from the request (R4-b fail-fast).
    vllm_model: str = ""
    # LLM API key (sensitive: K8s Secret injected in production).
    vllm_api_key: str = ""
    # DEPRECATED / unused (R4-b): same as ``embedding_api_base`` — the LLM
    # endpoint always comes from ``GenerateRequest.runtime_endpoint``.
    vllm_api_base: str = ""
    # Model context window, used for the CompactAndRefine segment budget.
    vllm_context_window: int = 32768
    # gRPC server bind address (Plan §2.3: stateless gRPC engine).
    # Override via GRPC_BIND_ADDR env var.
    grpc_bind_addr: str = "[::]:50052"


settings = Settings()
