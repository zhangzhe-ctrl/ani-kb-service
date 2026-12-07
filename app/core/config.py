"""kb-service configuration (SPEC §2.4).

KB-SPLIT-P3A (issue-061, ADR 0001 §四 #5 / §五-阶段3): configuration is
decoupled from the monorepo shared root `.env`. The kb-service loads its
own `.env` (repository root of this service, see `.env.example`), so the
service no longer reads the shared repo-root file. Environment names are
case-insensitive (pydantic-settings): these fields map to DATABASE_URL /
NATS_URL / VALKEY_URL (legacy REDIS_URL still readable via AliasChoices
fallback), or to the kb-dedicated
KB_EMBEDDING_MODEL / KB_EMBEDDING_DIM (falling back to the legacy shared
EMBEDDING_MODEL / EMBEDDING_DIM). Extra env vars are ignored
(``extra="ignore"``), so a shared environment remains safe.
"""
from pathlib import Path

from pydantic import AliasChoices, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# kb-service 自有 .env（本服务仓库根，随 KB-SPLIT-P5 整目录迁出——ADR
# §五-阶段3-配置脱钩）。以绝对路径锚定，不再依赖进程 CWD 命中 monorepo
# 根 `.env`；文件不存在时 pydantic-settings 静默跳过（仅走 os.environ）。
_KB_ENV_FILE = Path(__file__).resolve().parents[2] / ".env"


class Settings(BaseSettings):
    # gRPC server
    grpc_port: int = 50053
    # Inbound mTLS for the single KB gRPC listener. All three files must be
    # present and readable; missing material keeps the protected server from
    # becoming ready instead of starting an insecure listener.
    grpc_tls_ca_file: str = Field(
        default="", validation_alias=AliasChoices("KB_GRPC_TLS_CA_FILE")
    )
    grpc_tls_cert_file: str = Field(
        default="", validation_alias=AliasChoices("KB_GRPC_TLS_CERT_FILE")
    )
    grpc_tls_key_file: str = Field(
        default="", validation_alias=AliasChoices("KB_GRPC_TLS_KEY_FILE")
    )

    # PostgreSQL (asyncpg) — maps to env DATABASE_URL.
    # KB-SPLIT-P1F (issue-055, ADR 0001 §四 #1): kb-service 默认指向 kb
    # 专属 PostgreSQL 实例（deploy/docker/docker-compose.kb-pg.yml：
    # 127.0.0.1:5433/ani-kb-postgres），以最小权限应用角色 ani_app_user
    # 连接（deploy/init-scripts/kb-pg/00_kb_dedicated_roles.sql），不再默认共享库
    # localhost:5432/ani。生产/远程环境经 DATABASE_URL env 覆盖。
    database_url: str = "postgresql://ani_app_user:ani_app_dev_password@localhost:5433/kb"

    # rag-engine gRPC (Parse/Embed/Generate). Plan §3.4: the stateless
    # RPCs are accessed via gRPC (default localhost:50052).
    rag_engine_grpc_addr: str = "localhost:50052"

    # KB-SPLIT-P1G (issue-056, ADR 0001 §D1): kb 直连独立 Milvus 实例
    # （pymilvus 进 kb 进程，不经 Core vector-stores 中转）。
    # MILVUS_ADDR 与 rag-engine 同键。credentials 归 KB-SPLIT-P3A（#061）：
    # milvus_token 由 K8s Secret 注入（见 .env.example 占位符），不在
    # 提交物中落真实凭据；MILVUS_TOKEN 空 = 无鉴权连接（独立实例 dev 默认）。
    milvus_addr: str = "localhost:19530"
    milvus_token: str = ""
    # 客户端操作默认超时（秒）。D1 直连后 kb 与 Milvus 之间无中间层超时兜底，
    # 不传 timeout pymilvus 会无限等待（Milvus/etcd 挂起时拖死 Query/parse）。
    milvus_timeout: float = 10.0

    # KB-SPLIT-P1I (issue-058, ADR 0001 §D1): kb 自有 RustFS bucket 预签名
    # 直传。kb 不再经 Core objects 中转，正本 key `{kb_id}/{doc_id}`。
    # RUSTFS_* 键为新平台命名（RustFS 为 S3 兼容存储，客户端仍用 minio
    # SDK）；旧键 MINIO_* 经 AliasChoices 回退兼容，现有部署不破坏。
    # access/secret 归 KB-SPLIT-P3A（#061）：由 K8s Secret 注入
    # （见 .env.example 占位符），提交物中不落真实凭据。
    rustfs_endpoint: str = Field(
        default="localhost:9000",                    # 内网/ClusterIP 视角（stat）
        validation_alias=AliasChoices("RUSTFS_ENDPOINT", "MINIO_ENDPOINT"),
    )
    rustfs_public_endpoint: str = Field(             # presign 签名前缀 host；部署统一 https://ani-rustfs-svc.ani-platform:9000；空 = fallback 内网（仅 dev）
        default="",
        validation_alias=AliasChoices("RUSTFS_PUBLIC_ENDPOINT", "MINIO_PUBLIC_ENDPOINT"),
    )
    rustfs_access_key: str = Field(
        default="",
        validation_alias=AliasChoices("RUSTFS_ACCESS_KEY", "MINIO_ACCESS_KEY"),
    )
    rustfs_secret_key: str = Field(
        default="",
        validation_alias=AliasChoices("RUSTFS_SECRET_KEY", "MINIO_SECRET_KEY"),
    )
    # rustfs_secure 的 MINIO_USE_SSL 为共享键，MINIO_SECURE 是 e2e 测试
    # 既有键——AliasChoices 两者都认（Core Go 同语义先例 OBJECT_STORE_USE_SSL）。
    rustfs_secure: bool = Field(
        default=False,
        validation_alias=AliasChoices("RUSTFS_SECURE", "MINIO_SECURE", "MINIO_USE_SSL"),
    )
    # kb 自有 bucket（e2e compose 先例名；bucket 名不变，仅键名对齐
    # RustFS）；region 固定使 presign 纯本地计算（Core Go
    # defaultMinIORegion 先例）；presign TTL 默认 15 分钟（Core Go 先例，
    # SDK 上限 7 天）。
    rustfs_bucket: str = Field(
        default="ani-kb-docs",
        validation_alias=AliasChoices("RUSTFS_BUCKET", "MINIO_BUCKET"),
    )
    rustfs_region: str = Field(
        default="us-east-1",
        validation_alias=AliasChoices("RUSTFS_REGION", "MINIO_REGION"),
    )
    rustfs_presign_ttl_seconds: int = Field(
        default=900,
        validation_alias=AliasChoices("RUSTFS_PRESIGN_TTL_SECONDS", "MINIO_PRESIGN_TTL_SECONDS"),
    )

    # inference-service gRPC (internal control API). Used to resolve an
    # inference service version UUID (``inference_service_id``) to its cluster
    # runtime endpoint via ``inference.v1.InferenceServiceManager/
    # ResolveInternalEndpoint``; the endpoint is then passed through to
    # rag-engine so Embed/Generate connect directly to the tenant's own
    # inference service (no Gateway routing by API key).
    inference_service_grpc_addr: str = (
        "ani-inference-grpc.ani-system.svc.cluster.local:19090"
    )
    # mTLS: 服务端证书的 DNS SAN（``grpc.ssl_target_name_override``）。证书
    # 由 K8s Secret ``ani-kb-inference-tls`` 挂载到 cert_dir（ca.crt /
    # tls.crt / tls.key）。cert_dir 为空 = dev 明文连接（部署必须配置）。
    inference_service_tls_name: str = "ani-inference.ani.internal"
    inference_mtls_cert_dir: str = ""

    # 单租户部署的兜底推理服务版本 UUID（多租户必须由前端显式传 id，
    # 文档已标注该限制；空 = 未配置，缺省即报错不猜版本）。
    kb_embedding_service_id: str = ""
    kb_chat_service_id: str = ""
    # 启动自检所用租户（服务发布按租户隔离，自检同样不写死租户；空 =
    # 跳过解析自检，仅记录一条 info 日志）。
    kb_inference_selfcheck_tenant_id: str = ""

    # NATS (outbox dispatch) — maps to env NATS_URL.
    nats_url: str = "nats://localhost:4222"
    # Parse subject, consumed by the kb-service NATS consumer
    # (app/consumers/parse_consumer.py). KB-SPLIT-P4A (ADR 0001 §一-1.3):
    # this is the sole parse path — the legacy ``ani.tasks.kb.parse`` v1
    # subject and the ``kb_parse_consumer_enabled`` gate are not carried
    # over. The consumer is always on; the Outbox Dispatcher always
    # publishes here.
    nats_parse_subject_v2: str = "ani.tasks.kb.parse.v2"

    # P1 #24 full-KB rebuild: dedicated subject for kb.rebuild outbox
    # events (OutboxDispatcher routes event_type 'kb.rebuild' here via
    # subject_overrides), consumed by app/consumers/rebuild_consumer.py.
    # Distinct from the parse subjects: rebuild is a long serial job and
    # must not interleave with per-document parse traffic.
    nats_rebuild_subject: str = "ani.tasks.kb.rebuild.v1"

    # JetStream durable names (env NATS_PARSE_DURABLE / NATS_REBUILD_DURABLE).
    #
    # A JetStream durable is identified by (stream, durable_name). NATS is
    # shared platform infrastructure (nats.ani-platform), so two kb-service
    # deployments — each with its OWN database (e.g. kb_lab vs kb_p4test) —
    # that keep the default names bound the SAME durable and therefore form a
    # single consume group: whichever instance wins a delivery handles it
    # against its own DB. When the document is not in that DB the handler
    # logs "not found in kb_documents, skipping" and acks, which permanently
    # drops the message for the deployment that actually owns it (its
    # document stays parse_status=pending forever, with no error).
    #
    # Deployments that share a NATS cluster MUST override these (and the
    # subjects above) per environment. The names defaults preserve the
    # single-deployment behavior.
    nats_parse_durable: str = "kb-parse-consumer"
    nats_rebuild_durable: str = "kb-rebuild-consumer"

    # P1 #24: kb-service rebuild consumer flag (default OFF). When False
    # the consumer does not start; rebuild outbox events stay queued until
    # the flag is enabled (at-least-once via the outbox, no loss).
    kb_rebuild_consumer_enabled: bool = False

    # Valkey (session cache) — maps to env VALKEY_URL. AliasChoices keeps
    # the legacy REDIS_URL readable (same AliasChoices precedent as
    # embedding_model below), so existing deployments keep working. The
    # default keeps the ``redis://`` scheme: valkey-py speaks the same
    # wire protocol and accepts redis:// URLs.
    valkey_url: str = Field(
        default="redis://localhost:6379/0",
        validation_alias=AliasChoices("VALKEY_URL", "REDIS_URL"),
    )

    # S3-KB-CONTROL (tenant-space v1.8.4): stable deployment scope used by the
    # KB tenant fence. Gov's close-owners.json must use the same value for the
    # `kb` owner; every new KB acceptance locks this exact (tenant, scope) row
    # so it is serialized with FenceTenantKB.
    kb_tenant_scope_key: str = Field(
        default="kb",
        validation_alias=AliasChoices("KB_TENANT_SCOPE_KEY"),
    )

    # S3-KB-CONTROL: upload-window quiescence contract used by
    # CheckTenantKBDisposition (PURGE) and DrainTenantKB. The historical
    # presign upper bound must be the deployment's real maximum signing TTL,
    # not today's default; request duration is the verified upper bound for an
    # already-started PUT. Without these deployed/verified values the owner
    # reports UPLOADS_NOT_QUIESCED instead of pretending the write channel is
    # closed.
    kb_upload_close_legacy_max_ttl_seconds: int = 0
    kb_upload_close_max_request_duration_seconds: float = 0.0
    kb_upload_close_max_request_duration_verified: bool = False

    # Embedding model — KB-SPLIT-P3A (issue-061, ADR 0001 §一-1.4 /
    # §五-阶段3): renamed to kb-dedicated keys KB_EMBEDDING_MODEL /
    # KB_EMBEDDING_DIM and declares the source explicitly (kb's own .env).
    # AliasChoices keeps the legacy shared EMBEDDING_MODEL / EMBEDDING_DIM
    # readable (same AliasChoices precedent as rustfs_secure below), so an
    # existing shared environment still works while kb migrates to its own
    # keys.
    #
    # embedding_model 无默认向量模型：默认空串表示"未配置"（不 fail-fast，
    # 服务可启动）。CreateKB 优先用请求体显式值，缺省时回落本值；两者都
    # 为空则返回 INVALID_ARGUMENT（见 grpc_server.create_kb）。SiliconFlow
    # 端点只认全名前缀（如 "BAAI/bge-m3"；裸名 "bge-m3" 会 model_not_found），
    # 配置时需填完整名。
    embedding_model: str = Field(
        default="",
        validation_alias=AliasChoices("KB_EMBEDDING_MODEL", "EMBEDDING_MODEL"),
    )
    # embedding_dim 是"探测失败回退值"，不是维度真源：CreateKB/rebuild 用
    # 选定模型实测一条短文本取返回 dimension 自适应 collection 维度，仅当
    # 探测失败（网络异常/模型名无效等）才回落本值。
    embedding_dim: int = Field(
        default=1024,
        validation_alias=AliasChoices("KB_EMBEDDING_DIM", "EMBEDDING_DIM"),
    )

    model_config = SettingsConfigDict(
        # kb 自有 .env（非 monorepo 根）；绝对路径锚定，CWD 无关。
        env_file=_KB_ENV_FILE,
        env_file_encoding="utf-8",
        extra="ignore",
    )

    @field_validator("kb_tenant_scope_key")
    @classmethod
    def _validate_kb_tenant_scope_key(cls, value: str) -> str:
        if not (value or "").strip():
            raise ValueError("KB_TENANT_SCOPE_KEY must not be empty")
        return value


settings = Settings()
