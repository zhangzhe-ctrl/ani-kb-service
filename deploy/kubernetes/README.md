# KB Kubernetes 部署

KB 由两个服务组成，均部署在同一命名空间（示例 `ani-platform`，按现场调整）：

- **kb-service**：KB 领域服务。单进程双栈——gRPC `50053`（业务 RPC）+ HTTP `8002`（`/health`、`/readyz`、`/debug/tasks`、`/metrics`）。自管向量（Milvus collection）与对象（RustFS bucket），经 gRPC 依赖 rag-engine，不调用 Core；不提供 mTLS，集群内为明文 gRPC。
- **rag-engine**：无状态 RAG 核心（Parse/Embed/Generate/GenerateStream）。gRPC `50052` + HTTP `8001`（`/health`，gRPC 未启动时返回 503）。推理端点由 kb-service 每请求下发，自身不持有任何推理机地址。

governance 通过环境变量 `KB_SERVICE_GRPC_ADDR` 连接 `ani-kb-service.<namespace>.svc.cluster.local:50053`；未接线时其 KB 路由返回 503（接线方式见 ani-governance 仓库 `deploy/`）。

| 文件 | 用途 |
| --- | --- |
| [`kb.yaml.template`](kb.yaml.template) | 主清单模板，包含两个 ConfigMap、两个 ClusterIP Service 和两个单副本 Deployment。填写后应用这一个文件 |
| [`secrets.yaml.template`](secrets.yaml.template) | 敏感凭据 Secret 模板（kb 的 PG/Milvus/RustFS 凭据 + rag-engine 的 embedding/LLM API key） |

## 1. 确认首次部署的前置条件

主清单创建 KB 自己的 ConfigMap、Service 和 Deployment，并经 `envFrom` 注入配置与凭据。PostgreSQL、Milvus、RustFS、NATS、Valkey、inference-service 为外部依赖，不在本清单内。

| 项目 | 应用主清单前核对 |
| --- | --- |
| 命名空间 | 使用目标 kubeconfig，确认命名空间存在（示例为 `ani-platform`）；不存在时由有权限的运维身份 `kubectl create namespace <ns>` |
| 安装者权限 | 命名空间内对 ConfigMap、Secret、Service、Deployment 可 `get/create/patch`。用 `kubectl --context "$KB_CONTEXT" -n <ns> auth can-i --list` 核对 |
| 镜像 | `__KB_IMAGE__` / `__RAG_IMAGE__` 填已发布的镜像（`make image` 构建产物，版本取 `kb-v*` tag）。私有仓库时确认节点可拉取，必要时在命名空间准备 `kubernetes.io/dockerconfigjson` 拉取 Secret 并在 Pod spec 配置 `imagePullSecrets` |
| kb 专属 PostgreSQL | 已有独立实例（库 `kb`、用户 `ani_app_user`），且角色基线已按 `deploy/init-scripts/kb-pg/00_kb_dedicated_roles.sql`（或 `migrations/000`）建立 |
| Milvus | Pod 能解析并访问 `__KB_MILVUS_ADDR__`（默认端口 `19530`）；无鉴权时 Secret 中 `MILVUS_TOKEN` 置空 |
| RustFS | 预签名地址 `ani-rustfs-svc.ani-platform:9000` 需与 RustFS HTTPS 证书 SAN 匹配；bucket `ani-kb-docs` 可写 |
| NATS | Pod 能访问 JetStream（`__KB_NATS_URL__`）；stream/subject `ani.tasks.kb.parse.v2` 可用。多套部署共用同一 NATS 集群时必须改名 durable（见第 3 节） |
| Valkey | 可达即可；不可用时 Query 降级 DB-only，不阻塞就绪 |
| inference-service | `inference-service.ani-system.svc.cluster.local:9104` 可达（解析 served_model_name → 运行时端点） |

## 2. 准备凭据（Secret）

```bash
mkdir -p .work/deploy
cp deploy/kubernetes/secrets.yaml.template .work/deploy/secrets.yaml
```

| 键 | 说明 |
| --- | --- |
| `DATABASE_URL` | 格式 `postgresql://ani_app_user:<PG_PASSWORD>@<PG_HOST>:5433/kb` |
| `MILVUS_TOKEN` | 无鉴权连接置空字符串 |
| `RUSTFS_ACCESS_KEY` / `RUSTFS_SECRET_KEY` | RustFS 服务账号凭据 |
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

1. 将 `__KB_IMAGE__`、`__RAG_IMAGE__` 替换为已发布镜像，建议固定到发布 digest。
2. 将 `__KB_RAG_ENGINE_ADDR__` 替换为 rag-engine 集群内地址，如 `ani-rag-engine.ani-platform.svc.cluster.local:50052`（与实际命名空间一致）。
3. 将 `__KB_MILVUS_ADDR__`、`__KB_NATS_URL__`、`__KB_VALKEY_URL__` 替换为现场地址。
4. 将 `__KB_EMBEDDING_MODEL__`（必填，无默认）与 `__RAG_EMBEDDING_MODEL__`（兜底模型，一般与前者一致）替换为全名前缀模型名，如 `BAAI/bge-m3`。
5. 多套部署（各自独立数据库）共用同一 NATS 集群时，必须修改 `NATS_PARSE_DURABLE` / `NATS_REBUILD_DURABLE`（如 `kb-parse-consumer-<env>`），否则同名 durable 会并成一个消费组，消息被错误属主 ack 后永久丢失。
6. 命名空间不是 `ani-platform` 时，替换所有资源的 `namespace:` 字段。

已有安装以现场 ConfigMap、Secret、Service 和 Deployment 为基础，保留正在使用的镜像与地址，将本次改动合入现场清单。

## 4. 应用并检查

先确认没有遗漏的占位符，再 dry-run 校验权限与 API：

```bash
(
  set -eu
  if grep -RqE '__KB_[A-Z0-9_]+__|__RAG_[A-Z0-9_]+__' .work/deploy/kb.yaml .work/deploy/secrets.yaml; then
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
kubectl --context "$KB_CONTEXT" -n <ns> rollout status deployment/ani-kb-service --timeout=180s
kubectl --context "$KB_CONTEXT" -n <ns> rollout status deployment/ani-rag-engine --timeout=180s
kubectl --context "$KB_CONTEXT" -n <ns> logs deployment/ani-kb-service --tail=100
```

- `/readyz` 门控语义：仅数据库连接池 + outbox dispatcher + gRPC server 参与就绪判定；NATS / rag-engine / Milvus / RustFS 的不可用是设计内降级，只反映在 `dependencies` 字段，不会让 Pod 退出就绪。
- 验证数据链路：经 governance 发起一次知识库查询（governance 未接线时先在 governance Deployment 注入 `KB_SERVICE_GRPC_ADDR` 并重启）；确认文档上传后 `parse_status` 由 pending 变为完成（NATS outbox → parse consumer → rag-engine）。
- 更新 ConfigMap 或 Secret 后重启 Deployment 以加载新配置。更新镜像时按 `kb-v*` tag 剥离前缀作为镜像版本（`make image` 同一约定）。
