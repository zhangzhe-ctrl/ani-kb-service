# KB Kubernetes 部署

KB 由两个服务组成，均部署在同一命名空间（当前开发环境为 `ani-kb-lab`，按现场调整）：

- **kb-service**：KB 领域服务。单进程双栈——gRPC `50053`（业务 RPC）+ HTTP `8002`（`/health`、`/readyz`、`/debug/tasks`、`/metrics`）。自管向量（Milvus collection）与对象（RustFS bucket），经 gRPC 依赖 rag-engine，不调用 Core；不提供 mTLS，集群内为明文 gRPC。
- **rag-engine**：无状态 RAG 核心（Parse/Embed/Generate/GenerateStream）。gRPC `50052` + HTTP `8001`（`/health`，gRPC 未启动时返回 503）。推理端点由 kb-service 每请求下发，自身不持有任何推理机地址。

governance 通过环境变量 `KB_SERVICE_GRPC_ADDR` 连接 `kb-service.<namespace>.svc.cluster.local:50053`；未接线时其 KB 路由返回 503（接线方式见 ani-governance 仓库 `deploy/`）。

| 文件 | 用途 |
| --- | --- |
| [`kb.yaml.template`](kb.yaml.template) | 主清单模板，包含两个 ConfigMap、两个 ClusterIP Service 和两个单副本 Deployment。填写后应用这一个文件 |
| [`secrets.yaml.template`](secrets.yaml.template) | 敏感凭据 Secret 模板（PG 连接串、Milvus/RustFS 凭据、带凭据的 NATS/Valkey URL、embedding/LLM API key） |

## 1. 确认首次部署的前置条件

主清单创建 KB 自己的 ConfigMap、Service 和 Deployment，并经 `envFrom` 注入配置与凭据。PostgreSQL、Milvus、RustFS、NATS、Valkey、inference 控制面为外部依赖，不在本清单内。当前开发环境（10.10.1.66 集群）实际布局：

| 依赖 | 集群内地址 | 说明 |
| --- | --- | --- |
| kb 专属 PostgreSQL | `postgresql.ani-platform.svc.cluster.local:5432` | 库按环境区分（`kb` / `kb_lab` / `kb_p4test`），用户 `ani_app_user`；角色基线见 [`../init-scripts/kb-pg/`](../init-scripts/kb-pg/00_kb_dedicated_roles.sql) |
| Milvus | `ani-milvus.ani-platform.svc.cluster.local:19530` | kb 自管 collection |
| RustFS | `ani-rustfs-svc.ani-platform:9000` | HTTPS 自签 CA；预签名地址需与证书 SAN 匹配 |
| NATS | `nats.ani-platform.svc.cluster.local:4222` | JetStream；当前环境需用户名/密码，凭据在 URL 内放 Secret |
| Valkey | `valkey.ani-platform.svc.cluster.local:6379` | 当前环境需密码；不可用时 Query 降级 DB-only |
| inference 控制面 | 无固定服务 | 解析 served_model_name → 运行时端点；开发环境由 `p4-resolver-stub` 提供该 API（`:9104`），按现场填写 |

| 项目 | 应用主清单前核对 |
| --- | --- |
| 命名空间 | 确认命名空间存在（示例 `ani-kb-lab`）；不存在时由有权限的运维身份 `kubectl create namespace <ns>` |
| 安装者权限 | 命名空间内对 ConfigMap、Secret、Service、Deployment 可 `get/create/patch`。用 `kubectl --context "$KB_CONTEXT" -n <ns> auth can-i --list` 核对 |
| 镜像与拉取 | 镜像在集群内 Harbor（开发环境 `10.10.1.66:30003/ani-gpu-platform/...`，tag 如 `kb-20261126c`；`make image` 本地构建约定为 `harbor.ani.internal/ani/...`，推送目标按现场为准）。私有仓库需在命名空间准备 `kubernetes.io/dockerconfigjson` 拉取 Secret（开发环境名为 `p4-harbor-pull`）并在 Pod spec 配置 `imagePullSecrets` |
| RustFS CA | 命名空间需有 `ani-root-ca` Secret（键 `ca.crt`），主清单将其挂载到 `/etc/ani-ca` 并以 `SSL_CERT_FILE` 指向，供 RUSTFS_SECURE=true 的 HTTPS 校验使用 |
| NATS durable | 多套部署（各自独立数据库，如 `kb_lab` / `kb_p4test`）共用同一 NATS 集群时必须改名 durable（见第 3 节） |

## 2. 准备凭据（Secret）

```bash
mkdir -p .work/deploy
cp deploy/kubernetes/secrets.yaml.template .work/deploy/secrets.yaml
```

| 键 | 说明 |
| --- | --- |
| `DATABASE_URL` | 格式 `postgresql://ani_app_user:<PG_PASSWORD>@postgresql.ani-platform.svc.cluster.local:5432/<db>`。注意集群端口是 `5432`（`5433` 仅本地 docker-compose） |
| `MILVUS_TOKEN` | 无鉴权连接置空字符串 |
| `RUSTFS_ACCESS_KEY` / `RUSTFS_SECRET_KEY` | RustFS 服务账号凭据 |
| `NATS_URL` | 带凭据格式 `nats://<user>:<password>@nats.ani-platform.svc.cluster.local:4222`。**凭据在 URL 内，因此放 Secret 而非 ConfigMap** |
| `VALKEY_URL` | 带凭据格式 `redis://:<password>@valkey.ani-platform.svc.cluster.local:6379/0`。旧键 `REDIS_URL` 仍可读（AliasChoices 回退） |
| `EMBEDDING_API_KEY` / `VLLM_API_KEY` | rag-engine 出站推理端点凭据；无鉴权置空 |

填写后先做 server dry-run 再应用：

```bash
kubectl --context "$KB_CONTEXT" apply --dry-run=server -f .work/deploy/secrets.yaml && \
  kubectl --context "$KB_CONTEXT" apply -f .work/deploy/secrets.yaml
```

也可以改用 `kubectl create secret generic ani-kb-credentials --from-literal=...` 现场注入，键名保持一致。

## 3. 填写主清单

```bash
cp deploy/kubernetes/kb.yaml.template .work/deploy/kb.yaml
```

1. 将 `__KB_IMAGE__`、`__RAG_IMAGE__` 替换为现场镜像（开发环境为集群内 Harbor，如 `10.10.1.66:30003/ani-gpu-platform/kb-service:<tag>`）。
2. 私有仓库时取消 `imagePullSecrets` 注释并填写拉取 Secret 名称。
3. 将 `__KB_RAG_ENGINE_ADDR__` 替换为 rag-engine 集群内地址，如 `rag-engine.ani-kb-lab.svc.cluster.local:50052`（与实际命名空间一致）。
4. 将 `__KB_RESOLVER_ADDR__` 替换为 inference 控制面实际地址（开发环境为 `p4-resolver-stub.ani-kb-lab.svc.cluster.local:9104`）。
5. 将 `__KB_MILVUS_ADDR__` 替换为 Milvus 地址，如 `ani-milvus.ani-platform.svc.cluster.local:19530`。
6. 将 `__KB_EMBEDDING_MODEL__`（必填，无默认）与 `__RAG_EMBEDDING_MODEL__`（兜底模型，一般与前者一致）替换为模型名：SiliconFlow 端点用全名前缀（如 `BAAI/bge-m3`），自管模型填 served_model_name（经 resolver 解析）。
7. 多套部署共用同一 NATS 集群时，必须修改 `NATS_PARSE_DURABLE` / `NATS_REBUILD_DURABLE`（如 `kb-parse-consumer-<env>`），否则同名 durable 会并成一个消费组，消息被错误属主 ack 后永久丢失。
8. 命名空间不是 `ani-kb-lab` 时，替换所有资源的 `namespace:` 字段。

已有安装以现场 ConfigMap、Secret、Service 和 Deployment 为基础，保留正在使用的镜像与地址，将本次改动合入现场清单。注意现场存量部署可能仍在使用旧键 `MINIO_*` / `REDIS_URL`（代码经 AliasChoices 兼容读取），新部署统一使用 `RUSTFS_*` / `VALKEY_URL`。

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
