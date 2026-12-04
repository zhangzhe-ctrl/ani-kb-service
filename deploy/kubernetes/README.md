# KB Kubernetes 部署

KB 由两个服务组成，均部署在同一命名空间（示例 `ani-platform`，按现场调整）：

- **kb-service**：KB 领域服务。单进程双栈——gRPC `50053`（业务 RPC）+ HTTP `8002`（`/health`、`/readyz`、`/debug/tasks`、`/metrics`）。自管向量（Milvus collection）与对象（RustFS bucket），经 gRPC 依赖 rag-engine，不调用 Core；不提供 mTLS，集群内为明文 gRPC。
- **rag-engine**：无状态 RAG 核心（Parse/Embed/Generate/GenerateStream）。gRPC `50052` + HTTP `8001`（`/health`，gRPC 未启动时返回 503）。推理端点由 kb-service 每请求下发，自身不持有任何推理机地址。

governance 通过环境变量 `KB_SERVICE_GRPC_ADDR` 连接 `kb-service.<namespace>.svc.cluster.local:50053`；未接线时其 KB 路由返回 503（接线方式见 ani-governance 仓库 `deploy/`）。

| 文件 | 用途 |
| --- | --- |
| [`kb.yaml.template`](kb.yaml.template) | 主清单模板，包含两个 ConfigMap、两个 ClusterIP Service 和两个单副本 Deployment。填写后应用这一个文件 |
| [`secrets.yaml.template`](secrets.yaml.template) | 敏感凭据 Secret 模板（PG 连接串、Milvus/RustFS 凭据、带凭据的 NATS/Valkey URL、embedding/LLM API key） |
| [`UPGRADE.md`](UPGRADE.md) | 推理服务契约迁移（模型名 → 版本 UUID）的升级、回填与回滚步骤 |

## 1. 准备外部依赖（全新环境）

主清单只创建 KB 自己的 ConfigMap、Service 和 Deployment，配置与凭据经 `envFrom` 注入。以下依赖需在全新环境中预先就绪，不在本清单内：

| 依赖 | 准备要求 |
| --- | --- |
| kb 专属 PostgreSQL | 独立实例或平台 PG 中的专属库（建议库名 `kb`，多环境隔离时按环境命名），用户 `ani_app_user`；角色基线按 [`../init-scripts/kb-pg/00_kb_dedicated_roles.sql`](../init-scripts/kb-pg/00_kb_dedicated_roles.sql) 建立（与 `migrations/000` 一致，由 `make validate-pg-init-consistency` 门禁保证）。集群内 Service 端口通常为 `5432` |
| Milvus | 可达即可（默认端口 `19530`）；kb 自管 collection，无需预建。无鉴权时 Secret 中 `MILVUS_TOKEN` 置空 |
| RustFS（S3 兼容） | 预签名地址前缀需与 HTTPS 证书 SAN 匹配；bucket 按需创建（模板默认 `ani-kb-docs`）。需在部署命名空间创建 `ani-root-ca` Secret（键 `ca.crt`），主清单将其挂载到 `/etc/ani-ca` 并以 `SSL_CERT_FILE` 指向——kb-service 与 rag-engine 都经该 CA 访问 RustFS HTTPS（rag-engine 的 Parse 会直接下载预签名 URL）。当前部署形态出站 HTTPS 仅 RustFS，bundle 只需包含 RustFS 签发 CA；`SSL_CERT_FILE` 会替换进程默认信任链，未来若接入公网 HTTPS 端点需将公共根证书并入同一 bundle |
| NATS | JetStream 可达（默认 `4222`），subject `ani.tasks.kb.parse.v2` 由消费端自动使用。带鉴权时凭据写入 URL 并放 Secret |
| Valkey | 可选。不可用时 Query 降级 DB-only，不阻塞启动与就绪 |
| 推理服务（inference-service） | 需暴露 `inference.v1.InferenceServiceManager/ResolveInternalEndpoint`（模板占位 `__KB_INFERENCE_GRPC_ADDR__`），按 `inference_service_id`（版本 UUID）解析该租户运行地址；mTLS 客户端证书来自命名空间内 `ani-kb-inference-tls` Secret（键 `ca.crt` / `tls.crt` / `tls.key`）。从旧版（按模型名解析）升级见 [`UPGRADE.md`](UPGRADE.md) |

embedding 模型说明：`KB_EMBEDDING_MODEL` **不是部署必填项**——服务启动不依赖它。它是 CreateKB 未在请求体显式指定模型时的缺省回落值，两者皆空时 CreateKB 返回 INVALID_ARGUMENT。若所有 CreateKB 请求都显式携带模型名，该配置可留空。模型名经推理服务 resolver 解析为运行时端点，统一填推理服务可解析的 `served_model_name`（全名前缀格式如 `BAAI/bge-m3` 仅适用于 SiliconFlow 类直连端点；当前部署形态不支持公网 HTTPS 推理端点，不适用）。

多套部署（各自独立数据库）共用同一 NATS 集群时，必须修改 `NATS_PARSE_DURABLE` / `NATS_REBUILD_DURABLE`（如 `kb-parse-consumer-<env>`），否则同名 durable 会并成一个消费组：抢到对方消息的实例在自己库里查不到文档 → 记日志后 ack，消息永久丢失。

## 2. 准备凭据（Secret）

```bash
mkdir -p .work/deploy
cp deploy/kubernetes/secrets.yaml.template .work/deploy/secrets.yaml
```

| 键 | 说明 |
| --- | --- |
| `DATABASE_URL` | 格式 `postgresql://ani_app_user:<PG_PASSWORD>@<PG_HOST>:5432/kb` |
| `MILVUS_TOKEN` | 无鉴权连接置空字符串 |
| `RUSTFS_ACCESS_KEY` / `RUSTFS_SECRET_KEY` | RustFS 服务账号凭据 |
| `NATS_URL` | 带凭据格式 `nats://<user>:<password>@<NATS_HOST>:4222`。**凭据在 URL 内，因此放 Secret 而非 ConfigMap** |
| `VALKEY_URL` | 带凭据格式 `redis://:<password>@<VALKEY_HOST>:6379/0`。旧键 `REDIS_URL` 仍可读（AliasChoices 回退） |
| `EMBEDDING_API_KEY` / `VLLM_API_KEY` | rag-engine 出站推理端点凭据；无鉴权置空 |

RustFS 使用自签 CA 时，另需在部署命名空间准备 `ani-root-ca` Secret：

```bash
kubectl --context "$KB_CONTEXT" -n <ns> create secret generic ani-root-ca \
  --from-file=ca.crt=<RUSTFS_CA_DIR>/ca.crt
```

填写完成后先做 server dry-run 再应用：

```bash
kubectl --context "$KB_CONTEXT" apply --dry-run=server -f .work/deploy/secrets.yaml && \
  kubectl --context "$KB_CONTEXT" apply -f .work/deploy/secrets.yaml
```

也可以改用 `kubectl create secret generic ani-kb-credentials --from-literal=...` 现场注入，键名保持一致。

## 3. 填写主清单

```bash
cp deploy/kubernetes/kb.yaml.template .work/deploy/kb.yaml
```

1. 将 `__KB_IMAGE__`、`__RAG_IMAGE__` 替换为现场镜像（`make image` 本地构建约定 `harbor.ani.internal/ani/kb-service:<version>`，推送目标仓库以现场为准）。
2. 私有仓库时取消 `imagePullSecrets` 注释并填写拉取 Secret 名称。
3. 将 `__KB_RAG_ENGINE_ADDR__` 替换为 rag-engine 集群内地址，如 `rag-engine.ani-platform.svc.cluster.local:50052`（与实际命名空间一致）。
4. 将 `__KB_INFERENCE_GRPC_ADDR__` 替换为推理服务控制面地址（格式 `<host>:<port>`），并把 `__KB_INFERENCE_TLS_NAME__` 填为服务端证书 DNS SAN。
5. 单租户部署填写 `__KB_EMBEDDING_SERVICE_ID__` / `__KB_CHAT_SERVICE_ID__`（版本 UUID）作为兜底；多租户部署两者留空，由请求或 KB 行携带。需要启动自检时填 `__KB_SELFCHECK_TENANT_ID__`，否则留空。
6. 将 `__KB_MILVUS_ADDR__` 替换为 Milvus 地址（格式 `<host>:19530`）。
7. 按第 1 节语义决定是否填写 `__KB_EMBEDDING_MODEL__` / `__RAG_EMBEDDING_MODEL__`（后者仅作请求未携带模型名时的兜底，一般与前者一致）。
8. 命名空间不是 `ani-platform` 时，替换所有资源的 `namespace:` 字段，并同步 RustFS 预签名地址（`RUSTFS_ENDPOINT` / `RUSTFS_PUBLIC_ENDPOINT`）与证书 SAN。

## 4. 应用并检查

先确认没有遗漏的占位符，再 dry-run 校验权限与 API：

```bash
(
  set -eu
  # 先剔除注释行再查占位符（imagePullSecrets 的注释块中保留示例占位符）
  if grep -RvE '^\s*#' .work/deploy/kb.yaml .work/deploy/secrets.yaml | grep -qE '__KB_[A-Z0-9_]+__|__RAG_[A-Z0-9_]+__'; then
    echo 'KB 清单还有未填写的参数（无鉴权项应置为空字符串而非保留占位符）' >&2
    exit 1
  fi
  kubectl --context "$KB_CONTEXT" apply --dry-run=server -f .work/deploy/secrets.yaml
  kubectl --context "$KB_CONTEXT" apply --dry-run=server -f .work/deploy/kb.yaml
)
```

确认检查通过后执行：

```bash
kubectl --context "$KB_CONTEXT" apply -f .work/deploy/secrets.yaml
kubectl --context "$KB_CONTEXT" apply -f .work/deploy/kb.yaml
kubectl --context "$KB_CONTEXT" -n <ns> rollout status deployment/kb-service --timeout=180s
kubectl --context "$KB_CONTEXT" -n <ns> rollout status deployment/rag-engine --timeout=180s
kubectl --context "$KB_CONTEXT" -n <ns> logs deployment/kb-service --tail=100
```

- 探针语义：`startupProbe`（`/health`，60×3s）覆盖启动期连接 PG/Milvus/RustFS/NATS 的耗时；`/readyz` 仅以数据库连接池 + outbox dispatcher + gRPC server 门控流量，NATS / rag-engine / Milvus / RustFS 的不可用是设计内降级，只反映在 `dependencies` 字段。
- 验证数据链路：经 governance 发起一次知识库查询（governance 未接线时先在 governance Deployment 注入 `KB_SERVICE_GRPC_ADDR` 并重启）；确认文档上传后 `parse_status` 由 pending 变为完成（NATS outbox → parse consumer → rag-engine）。
- 更新 ConfigMap 或 Secret 后重启 Deployment 以加载新配置。

## 附：开发集群参考对照（仅辅助验证本文档，非目标环境）

下表来自 10.10.1.66 开发集群实查，用于核对本文档流程是否可走通；其中的命名空间（`ani-kb-lab`）、镜像 tag 等均为该环境特有，不要照抄到全新环境。

| 本文档条目 | 10.10.1.66 实际值 |
| --- | --- |
| 部署命名空间 | `ani-kb-lab`（服务名 `kb-service` / `rag-engine`，另有 `p4-embed` 测试桩） |
| PostgreSQL | `postgresql.ani-platform.svc.cluster.local:5432`，库按环境区分（`kb_lab` / `kb_p4test`） |
| Milvus | `ani-milvus.ani-platform.svc.cluster.local:19530` |
| RustFS | `ani-rustfs-svc.ani-platform:9000`，CA 来自命名空间已有 `ani-root-ca` Secret |
| NATS | `nats.ani-platform.svc.cluster.local:4222`（带用户名/密码） |
| Valkey | `valkey.ani-platform.svc.cluster.local:6379`（带密码） |
| resolver | 该环境尚未接入正式推理服务：需按 UPGRADE.md 配置 `INFERENCE_SERVICE_GRPC_ADDR` 指向实现 `inference.v1` 的服务，原先的 `p4-resolver-stub` 已随旧契约移除 |
| 镜像 | 集群内 Harbor `10.10.1.66:30003/ani-gpu-platform/...`，日期式 tag（如 `kb-20261126c`），拉取 Secret `p4-harbor-pull` |
