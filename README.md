# ANI 知识库服务（kb-service）

当前实现见 [源码 Wiki](openwiki/quickstart.md)。

ANI 平台的知识库领域服务：管理知识库（KB）、文档与解析产物、向量检索与多轮问答会话。
以 gRPC 对外提供业务 RPC，同进程附带 FastAPI 端点用于健康检查与指标暴露。

拆分背景与领域边界见 [ADR 0001](docs/adr/0001-split-kb-from-core.md)；文档入口见
[docs/START-HERE.md](docs/START-HERE.md)。

## 职责边界

本服务自持三个领域资源，遵循 ADR 0001 的 D1/D3 裁定：

| 资源 | 归属方式 | 说明 |
|---|---|---|
| 向量库 | **自管**（D1） | 直连 Milvus（`:19530`），不经 Core；KB 维度按所选 embedding 模型实测自适应 |
| 对象存储 | **自管**（D1） | 直连 S3 兼容存储（RustFS，`:9000`），原始文档与解析产物；上传走预签名 URL 浏览器直传 |
| 身份/权限 | **不自管**（D2） | 租户与鉴权由控制面（governance）负责，本服务只接收已鉴权的 `tenant_id` |
| Core | **不调用**（D3） | 无调用即无契约 |

对外 REST 由 governance 转发到本服务的 gRPC；本服务不直接暴露业务 REST。

## 架构

```
浏览器 ──presign PUT──────────────► 对象存储（RustFS）
   │                                    ▲
   └─ REST ─► governance ──gRPC──► kb-service ──gRPC──► rag-engine（Parse/Embed/Generate）
                                     │  │  │
                                     │  │  └──► inference-service（解析模型运行时端点）
                                     │  └─────► Milvus / Valkey / PostgreSQL
                                     └────────► NATS（outbox → 解析任务）
```

| 端口 | 协议 | 用途 |
|---|---|---|
| 8002 | HTTP | `/health`、`/readyz`、`/metrics`（uvicorn） |
| 50053 | gRPC | 业务 RPC（`kb.v1.KBService`）与租户生命周期 RPC（`kb.v1.TenantKBLifecycleService`，入站 mTLS） |
| 50052 | gRPC | rag-engine（本服务作为客户端） |

**双事件循环**：uvicorn 循环负责 outbox 派发与解析/重建消费者，专用 gRPC 循环负责业务 RPC。
asyncpg 连接池、Valkey 客户端、Milvus 客户端均按所属循环分别创建，**不可跨循环复用**——
详见 [main.py](main.py) 的启动顺序说明。

`/readyz` 的放行条件是 `db` + `outbox_dispatcher` + `grpc` 三项，满足时返回 HTTP 200，否则返回 HTTP 503；NATS、Valkey、rag-engine、
Milvus、RustFS 只作为依赖健康上报，**不参与放行判定**（其不可用属设计内降级，见
[docs/specs/observability.md](docs/specs/observability.md)）。

## 目录结构

```
app/
  api/grpc_server.py        gRPC 服务实现（KBServiceServicer）
  core/config.py            配置（pydantic-settings，只读仓库根 .env）
  services/                 编排层：parse / query / retrieve / rrf
  repositories/             数据访问（kb 表 SQL 唯一存放处）
  object_store/             RustFS（S3 兼容）客户端与预签名
  vector_store/             Milvus 客户端
  rag_engine/               rag-engine gRPC 客户端 + 生成的 pb2
  inference_service/        inference-service gRPC 客户端
  consumers/                NATS 解析 / 重建消费者
  outbox/                   事务性 outbox 派发器
  session/                  Valkey 多轮会话缓存
  observability/            领域指标与日志关联
  generated/                kb.v1 / common.v1 生成物
proto/                      契约单一真源（kb / common / rag / inference 四组）
migrations/                 PostgreSQL 业务迁移 001-017 与后续增量
scripts/                    架构与迁移门禁脚本
rag-engine/                 同仓的解析引擎服务（独立门禁与发布）
tests/                      单元与契约测试
```

## 快速开始（本地）

前置：Python 3.11，以及 PostgreSQL、Milvus、S3 兼容存储、Valkey（rag-engine 可选，缺省时
解析链路不可用但服务可启动）。

~~~bash
# 1. 依赖
python -m venv .venv
.venv/bin/pip install -r requirements.txt      # Windows: .venv\Scripts\pip install -r requirements.txt

# 2. 配置（.env 不得入库）
cp .env.example .env
#    至少填 DATABASE_URL / RUSTFS_ACCESS_KEY / RUSTFS_SECRET_KEY / KB_EMBEDDING_MODEL

# 3. 按下方部署说明准备管理 LOGIN、实际迁移 LOGIN 和应用身份。
# 通过受控环境注入 ATLAS_DATABASE_URL，DATABASE_URL 仍为业务运行身份。
export ATLAS_DATABASE_URL="${ATLAS_DATABASE_URL:?需要实际迁移 LOGIN 的连接}"
export ATLAS_NO_UPDATE_NOTIFIER=1
PGSERVICE="$KB_BOOTSTRAP_PGSERVICE" psql -X -v ON_ERROR_STOP=1 \
  -f deploy/init-scripts/kb-pg/00_kb_dedicated_roles.sql &&
atlas migrate validate --dir file://migrations &&
atlas migrate apply --env app --tx-mode file &&
atlas migrate status --env app
~~~

管理连接和迁移连接的注入方式见 [部署说明](deploy/README.md#数据库迁移)。迁移完成后，通过实际应用连接核对业务表和序列权限再启动。

~~~bash
python main.py  # uvicorn :8002 + gRPC :50053 单进程
~~~

验证：

```bash
curl -s localhost:8002/health     # {"status":"ok"}
curl -s localhost:8002/readyz     # status=ok 表示 db/outbox/grpc 三项就绪
```

配置项全量说明见 [.env.example](.env.example)；部署侧环境变量与踩坑记录见
[docs/runbook/deployment-guide.md](docs/runbook/deployment-guide.md)。推理服务从
「按模型名解析」迁移到「按推理服务版本 UUID 解析」的升级、旧数据回填与回滚步骤见
[deploy/kubernetes/UPGRADE.md](deploy/kubernetes/UPGRADE.md)。

## gRPC 接口

`kb.v1.KBService`（源：[proto/kb/v1/kb_service.proto](proto/kb/v1/kb_service.proto)，共 27 个 RPC）：

| 分组 | RPC |
|---|---|
| 知识库 | `CreateKB`、`GetKB`、`ListKBs`、`UpdateKB`、`DeleteKB` |
| 文档 | `GetDocumentUploadURL`、`CompleteDocumentUpload`、`GetDocument`、`ListDocuments`、`DeleteDocument`、`ReparseDocument`、`ListDocumentChunks` |
| 产物取用 | `GetObjectURL`（签发对外视角的预签名 GET URL） |
| 检索问答 | `Query`、`Retrieve`（server stream）、`ListKBCitations` |
| 会话 | `ListKBSessions`、`GetSessionMessages`、`DeleteSession` |
| 配置与权限 | `GetKBConfig`、`UpdateKBConfig`、`GetKBPermissions`、`UpdateKBPermissions` |
| 运维 | `RebuildKB`、`ListKBAuditLogs`、`ListOperations`、`GetOperation` |

**上传三步流**：`GetDocumentUploadURL` 取预签名 PUT → 客户端直传对象存储 →
`CompleteDocumentUpload`（幂等，`idempotency_key` 必须为 UUID）触发解析。

**预签名地址约定**：上传与产物取用统一按 `https://ani-rustfs-svc.ani-platform:9000` 前缀签发，
由 `RUSTFS_PUBLIC_ENDPOINT` + `RUSTFS_SECURE=true` 控制，见
[docs/runbook/kb-upload-presign-prefix.md](docs/runbook/kb-upload-presign-prefix.md)。

契约版本管理（单一真源 + byte-identical pin + 生成命令）见
[docs/specs/proto-contract.md](docs/specs/proto-contract.md)。

## 构建与发布

```bash
make image          # docker buildx build，镜像名 $(REGISTRY)/kb-service:$(VERSION)
make help           # 列出全部目标
```

版本取 kb 专属 git tag `kb-v*.*.*`（`git describe --match 'kb-v*'`），镜像 tag 与 git tag 映射
见 [docs/specs/semver-tagging.md](docs/specs/semver-tagging.md)。运行时镜像以非 root（uid 10001）
启动，入口 `python main.py`，暴露 8002 / 50053。

## 门禁

```bash
make lint                  # ruff 硬错误子集（E9,F63,F7,F82）+ mypy scripts
make validate-architecture # KB 表 SQL 集中化
make validate-migrations   # 原始迁移 SQL 与 atlas.sum 校验
make test-python           # pytest
make test                  # 以上全部
```

CI 见 [.github/workflows/kb-service-ci.yml](.github/workflows/kb-service-ci.yml)（全分支门禁、
`kb-v*.*.*` tag 触发镜像发布）；rag-engine 由
[.github/workflows/rag-engine-ci.yml](.github/workflows/rag-engine-ci.yml) 独立负责。

## 文档

| 文档 | 内容 |
|---|---|
| [docs/START-HERE.md](docs/START-HERE.md) | 文档导航与冲突裁决 |
| [docs/adr/0001-split-kb-from-core.md](docs/adr/0001-split-kb-from-core.md) | 拆分 ADR（D1-D4 裁定、阶段方案） |
| [docs/execution/status.md](docs/execution/status.md) | 拆分执行状态（唯一真实来源） |
| [docs/specs/](docs/specs/) | 行为规格：proto 契约、SemVer、可观测性 |
| [docs/runbook/deployment-guide.md](docs/runbook/deployment-guide.md) | 部署指南与踩坑实录 |
| [docs/runbook/storage-ops.md](docs/runbook/storage-ops.md) | 存储运维（Milvus / bucket / 预签名） |
| [docs/runbook/kb-upload-presign-prefix.md](docs/runbook/kb-upload-presign-prefix.md) | 上传预签名前缀约定 |
