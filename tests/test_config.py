"""Tests for kb-service configuration (issue-006 / SPEC §2.4).

KB-SPLIT-P3A (issue-061, ADR 0001 §四 #5 / §五-阶段3): kb-service loads its
own `.env` (not the monorepo shared root). Verifies the Settings model
still loads without crashing on unrelated env vars (AUTH_*, GATEWAY_PORT,
etc. belong to other ANI services, ``extra=ignore``), that the field names
map to the project env conventions (DATABASE_URL / NATS_URL / VALKEY_URL)
and the kb-dedicated KB_EMBEDDING_MODEL /
KB_EMBEDDING_DIM (legacy shared EMBEDDING_MODEL / EMBEDDING_DIM kept
readable via AliasChoices), and that malformed config fails fast.
"""
import os
import sys

import pytest

_SERVICE_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, _SERVICE_ROOT)

from app.core.config import Settings


def test_settings_instantiate_with_extra_env_vars_ignored():
    """Shared .env has many unrelated keys; kb-service must not crash (extra=ignore)."""
    # Simulate a shared .env with unrelated keys plus kb-service keys.
    env = {
        "AUTH_JWT_ISSUER": "ani-dev",             # not for kb-service
        "GATEWAY_PORT": "8080",                   # not for kb-service
        "GRPC_PORT": "50199",                     # kb-service
        "DATABASE_URL": "postgres://u:p@h:5432/d",  # kb-service
        "NATS_URL": "nats://h:4222",              # kb-service
        "VALKEY_URL": "redis://h:6379/0",         # kb-service
    }
    with _patch_env(env):
        s = Settings()
    assert s.grpc_port == 50199
    assert s.database_url == "postgres://u:p@h:5432/d"
    assert s.nats_url == "nats://h:4222"
    assert s.valkey_url == "redis://h:6379/0"

def test_settings_rustfs_keys_follow_env():
    """KB-SPLIT-P1I (issue-058, ADR 0001 §D1): RUSTFS_* env vars must map
    onto the kb-service RustFS settings (case-insensitive pydantic-settings)
    — presigned direct upload to kb's own bucket (RustFS is S3-compatible;
    the client keeps using the minio SDK)."""
    env = {
        "RUSTFS_ENDPOINT": "10.0.0.10:9000",
        "RUSTFS_PUBLIC_ENDPOINT": "10.10.1.66:31950",
        "RUSTFS_ACCESS_KEY": "ak",
        "RUSTFS_SECRET_KEY": "sk",
        "RUSTFS_SECURE": "true",
        "RUSTFS_BUCKET": "kb-docs-prod",
        "RUSTFS_PRESIGN_TTL_SECONDS": "600",
    }
    with _patch_env(env):
        s = Settings(_env_file=None)
    assert s.rustfs_endpoint == "10.0.0.10:9000"
    assert s.rustfs_public_endpoint == "10.10.1.66:31950"
    assert s.rustfs_access_key == "ak"
    assert s.rustfs_secret_key == "sk"
    assert s.rustfs_secure is True
    assert s.rustfs_bucket == "kb-docs-prod"
    assert s.rustfs_presign_ttl_seconds == 600


def test_settings_rustfs_reads_legacy_minio_env():
    """Env-name migration: with RUSTFS_* absent, the legacy MINIO_* keys
    (incl. the shared-key MINIO_USE_SSL) stay readable via AliasChoices
    fallback — existing deployments that still export MINIO_* keep working.
    New-name keys win when both are present (declared first)."""
    env = {k: None for k in (
        "RUSTFS_ENDPOINT", "RUSTFS_PUBLIC_ENDPOINT", "RUSTFS_ACCESS_KEY",
        "RUSTFS_SECRET_KEY", "RUSTFS_SECURE", "RUSTFS_BUCKET",
        "RUSTFS_REGION", "RUSTFS_PRESIGN_TTL_SECONDS",
    )}
    env.update({
        "MINIO_ENDPOINT": "10.0.0.10:9000",
        "MINIO_PUBLIC_ENDPOINT": "10.10.1.66:31950",
        "MINIO_ACCESS_KEY": "ak",
        "MINIO_SECRET_KEY": "sk",
        "MINIO_USE_SSL": "true",
        "MINIO_BUCKET": "kb-docs-prod",
        "MINIO_PRESIGN_TTL_SECONDS": "600",
    })
    with _patch_env(env):
        s = Settings(_env_file=None)
    assert s.rustfs_endpoint == "10.0.0.10:9000"
    assert s.rustfs_public_endpoint == "10.10.1.66:31950"
    assert s.rustfs_access_key == "ak"
    assert s.rustfs_secret_key == "sk"
    assert s.rustfs_secure is True
    assert s.rustfs_bucket == "kb-docs-prod"
    assert s.rustfs_presign_ttl_seconds == 600


def test_settings_valkey_reads_legacy_redis_url_env():
    """Env-name migration: with VALKEY_URL absent, the legacy REDIS_URL
    stays readable via AliasChoices fallback (same precedent as
    embedding_model) — existing deployments that still export REDIS_URL
    keep working."""
    env = {"VALKEY_URL": None, "REDIS_URL": "redis://legacy:6379/3"}
    with _patch_env(env):
        s = Settings(_env_file=None)
    assert s.valkey_url == "redis://legacy:6379/3"


def test_settings_rustfs_defaults():
    """No env override → kb's own bucket defaults (e2e compose precedent
    bucket name; fixed region makes presign purely local; 15-minute TTL
    mirroring the Core Go precedent). Both new and legacy env-name keys are
    cleared so a host exporting MINIO_*/RUSTFS_* cannot skew the defaults."""
    env = {k: None for k in (
        "RUSTFS_ENDPOINT", "RUSTFS_PUBLIC_ENDPOINT", "RUSTFS_ACCESS_KEY",
        "RUSTFS_SECRET_KEY", "RUSTFS_SECURE", "RUSTFS_BUCKET",
        "RUSTFS_REGION", "RUSTFS_PRESIGN_TTL_SECONDS",
        "MINIO_ENDPOINT", "MINIO_PUBLIC_ENDPOINT", "MINIO_ACCESS_KEY",
        "MINIO_SECRET_KEY", "MINIO_USE_SSL", "MINIO_SECURE", "MINIO_BUCKET",
        "MINIO_REGION", "MINIO_PRESIGN_TTL_SECONDS",
    )}
    with _patch_env(env):
        s = Settings(_env_file=None)
    assert s.rustfs_endpoint == "localhost:9000"
    assert s.rustfs_public_endpoint == ""
    assert s.rustfs_bucket == "ani-kb-docs"
    assert s.rustfs_region == "us-east-1"
    assert s.rustfs_presign_ttl_seconds == 900
    assert s.rustfs_secure is False


def test_settings_default_database_url_points_to_kb_dedicated_instance():
    """KB-SPLIT-P1F (issue-055, ADR 0001 §四 #1): the default connection
    string must point at the kb-dedicated PostgreSQL instance (port 5433,
    database kb) using the least-privilege application role ani_app_user —
    not the shared library (localhost:5432/ani)."""
    with _patch_env({"DATABASE_URL": None}):
        s = Settings(_env_file=None)
    assert s.database_url == (
        "postgresql://ani_app_user:ani_app_dev_password@localhost:5433/kb"
    )


def test_settings_embedding_model_has_no_default():
    """No env override → embedding_model is empty ("unset"), NOT a hardcoded
    default model. CreateKB falls back to this value when the request omits
    embedding_model and rejects the call (INVALID_ARGUMENT) when both are
    empty, instead of silently using a default. embedding_dim keeps 1024 as
    the probe-failure fallback (not the dimension source of truth)."""
    # _env_file=None 只禁 .env 文件，os.environ 仍会被 pydantic-settings 读取；
    # 显式清除新旧两套键（宿主机/CI 若导出过会让默认值断言假阳性失败）。
    with _patch_env({k: None for k in (
        "KB_EMBEDDING_MODEL", "KB_EMBEDDING_DIM",
        "EMBEDDING_MODEL", "EMBEDDING_DIM",
    )}):
        s = Settings(_env_file=None)
    assert s.embedding_model == ""
    assert s.embedding_dim == 1024


def test_settings_embedding_keys_follow_kb_dedicated_env():
    """KB-SPLIT-P3A (issue-061): the kb-dedicated KB_EMBEDDING_MODEL /
    KB_EMBEDDING_DIM env vars override the defaults — CreateKB's fallback
    and the vector-store dimension follow kb's own keys."""
    env = {"KB_EMBEDDING_MODEL": "Qwen/Qwen3-Embedding-4B", "KB_EMBEDDING_DIM": "2560"}
    with _patch_env(env):
        s = Settings(_env_file=None)
    assert s.embedding_model == "Qwen/Qwen3-Embedding-4B"
    assert s.embedding_dim == 2560


def test_settings_embedding_keys_read_legacy_shared_env():
    """AliasChoices keeps the legacy shared EMBEDDING_MODEL / EMBEDDING_DIM
    readable while kb migrates to its own keys (shared-environment
    compatibility; same AliasChoices precedent as rustfs_secure)."""
    env = {"EMBEDDING_MODEL": "Qwen/Qwen3-Embedding-4B", "EMBEDDING_DIM": "2560"}
    with _patch_env(env):
        s = Settings(_env_file=None)
    assert s.embedding_model == "Qwen/Qwen3-Embedding-4B"
    assert s.embedding_dim == 2560


def test_settings_kb_dedicated_embedding_key_wins_over_legacy():
    """When both keys are present, the kb-dedicated key takes precedence
    (declared first in AliasChoices)."""
    env = {
        "KB_EMBEDDING_MODEL": "kb-model",
        "EMBEDDING_MODEL": "legacy-model",
        "KB_EMBEDDING_DIM": "512",
        "EMBEDDING_DIM": "1024",
    }
    with _patch_env(env):
        s = Settings(_env_file=None)
    assert s.embedding_model == "kb-model"
    assert s.embedding_dim == 512


def test_settings_malformed_embedding_dim_fails_fast():
    """Malformed config must fail fast (pydantic validation error), not
    silently coerce to the default — a non-integer dimension is rejected
    at construction time."""
    with _patch_env({"KB_EMBEDDING_DIM": "not-an-int"}):
        with pytest.raises(Exception):
            Settings(_env_file=None)


import contextlib


@contextlib.contextmanager
def _patch_env(env):
    """Set env vars from ``env``; a None value clears (pops) the var."""
    old = {}
    for k, v in env.items():
        old[k] = os.environ.get(k)
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = v
    try:
        yield
    finally:
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
