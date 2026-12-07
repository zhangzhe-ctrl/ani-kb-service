# KB Kubernetes 部署

KB 由两个服务组成，均部署在同一命名空间（示例 `ani-platform`，按现场调整）：

- **kb-service**：KB 领域服务。单进程双栈——gRPC `50053`（业务 RPC，入站 mTLS）+ HTTP `8002`（`/health`、`/readyz`、`/metrics`）。自管向量（Milvus collection）与对象（RustFS bucket），经 gRPC 依赖 rag-engine，不调用 Core；gRPC 服务端证书与客户端 CA 由部署 Secret 提供。
- **rag-engine**：无状态 RAG 核心（Parse/Embed/Generate/GenerateStream）。gRPC `50052` + HTTP `8001`（`/health`，gRPC 未启动时返回 503）。推理端点由 kb-service 每请求下发，自身不持有任何推理机地址。

governance 通过环境变量 `KB_SERVICE_GRPC_ADDR` 连接 `kb-service.<namespace>.svc.cluster.local:50053`；未接线时其 KB 路由返回 503（接线方式见 ani-governance 仓库 `deploy/`）。

| 文件 | 用途 |
| --- | --- |
| [`kb.yaml.template`](kb.yaml.template) | 主清单模板，包含两个 ConfigMap、两个 ClusterIP Service 和两个单副本 Deployment。填写后应用这一个文件 |
| [`kb-networkpolicy.yaml.template`](kb-networkpolicy.yaml.template) | **S3-KB-CONTROL 强制前提**：kb-service 入站 NetworkPolicy（gRPC 50053 只允许 `ani-system` 的 governance Pod；HTTP 8002 只允许 `ani-system`）。必须与主清单一起应用并验证 |
| [`secrets.yaml.template`](secrets.yaml.template) | 敏感凭据 Secret 模板（PG 连接串、Milvus/RustFS 凭据、带凭据的 NATS/Valkey URL、embedding/LLM API key） |
| [`UPGRADE.md`](UPGRADE.md) | 推理服务契约迁移（模型名 → 版本 UUID）的升级、回填与回滚步骤 |

## 1. 准备外部依赖（全新环境）

主清单只创建 KB 自己的 ConfigMap、Service 和 Deployment，配置与凭据经 `envFrom` 注入。以下依赖需在全新环境中预先就绪，不在本清单内：

| 依赖 | 准备要求 |
| --- | --- |
| kb 专属 PostgreSQL | 独立实例或平台 PG 中的专属库（建议库名 `kb`，多环境隔离时按环境命名），用户 `ani_app_user`；角色基线按 [`../init-scripts/kb-pg/00_kb_dedicated_roles.sql`](../init-scripts/kb-pg/00_kb_dedicated_roles.sql) 建立（唯一角色准备来源）。集群内 Service 端口通常为 `5432` |
| Milvus | 可达即可（默认端口 `19530`）；kb 自管 collection，无需预建。无鉴权时 Secret 中 `MILVUS_TOKEN` 置空 |
| RustFS（S3 兼容） | 预签名地址前缀需与 HTTPS 证书 SAN 匹配；bucket 按需创建（模板默认 `ani-kb-docs`）。需在部署命名空间创建 `ani-root-ca` Secret（键 `ca.crt`），主清单将其挂载到 `/etc/ani-ca` 并以 `SSL_CERT_FILE` 指向——kb-service 与 rag-engine 都经该 CA 访问 RustFS HTTPS（rag-engine 的 Parse 会直接下载预签名 URL）。当前部署形态出站 HTTPS 仅 RustFS，bundle 只需包含 RustFS 签发 CA；`SSL_CERT_FILE` 会替换进程默认信任链，未来若接入公网 HTTPS 端点需将公共根证书并入同一 bundle |
| NATS | JetStream 可达（默认 `4222`），subject `ani.tasks.kb.parse.v2` 由消费端自动使用。带鉴权时凭据写入 URL 并放 Secret |
| Valkey | 可选。不可用时 Query 降级 DB-only，不阻塞启动与就绪 |
| 推理服务（inference-service） | 需暴露 `inference.v1.InferenceServiceManager/ResolveInternalEndpoint`（模板占位 `__KB_INFERENCE_GRPC_ADDR__`），按 `inference_service_id`（版本 UUID）解析该租户运行地址；mTLS 客户端证书来自命名空间内 `ani-kb-inference-tls` Secret（键 `ca.crt` / `tls.crt` / `tls.key`）。从旧版（按模型名解析）升级见 [`UPGRADE.md`](UPGRADE.md) |
| NetworkPolicy 执行 CNI | 集群 CNI 必须实际执行 `networking.k8s.io/v1` NetworkPolicy。仅创建对象而 CNI 不执行时，任何 Pod 都可伪造 lifecycle metadata 调用；该环境不得启用 KB lifecycle |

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
9. S3-KB-CONTROL 启用前：`KB_TENANT_SCOPE_KEY` 必须与 Gov `close-owners.json` 中 `owner_service="kb"` 行的 `scope_key` 一致（预检、Fence、Drain、Dispose 均核对该值）。PURGE 还需按现场历史签发上限和实测 PUT 时长填写 `KB_UPLOAD_CLOSE_LEGACY_MAX_TTL_SECONDS` / `KB_UPLOAD_CLOSE_MAX_REQUEST_DURATION_SECONDS` 并将 `KB_UPLOAD_CLOSE_MAX_REQUEST_DURATION_VERIFIED` 置 `true`；未验证时保持默认 `0/0/false`，预检会返回 `UPLOADS_NOT_QUIESCED` 而不是先关户。
10. 复制 NetworkPolicy 模板并核对：`cp deploy/kubernetes/kb-networkpolicy.yaml.template .work/deploy/kb-networkpolicy.yaml`。将 `metadata.namespace`、`spec.podSelector.matchLabels.app` 与主清单中的 kb-service Namespace/Pod label 对齐；确认 `ani-system` 命名空间带 `kubernetes.io/metadata.name` 标签（Kubernetes 1.21+ 自动添加），并确认 governance Pod 实际带 `app.kubernetes.io/name=ani-governance`（当前 Chart 的 selector label）。现场若使用不同 governance label，必须先改策略，不能直接启用 lifecycle。
11. S3-KB-DATA 处置（`DisposeTenantKB`）按原 KB 行、KB_CREATE 目标和 RustFS `{kb_id}/` 前缀逐项清理，并按完整版本合同清退：预检只读枚举该范围内的全部对象版本和 delete marker（`list_objects(include_version=True)`），执行依次为 INVENTORY → 删除内容版本 → 完整 VERIFY_DATA 确认 → 删除 marker → FINAL_SCAN 全空确认。bucket 为 Enabled/Suspended 不再单独构成拒绝；版本枚举/分页失败保持 unknown，不能按空范围继续。运行动作需要 MinIO/S3 的版本列举与指定版本删除权限（如 `s3:ListBucketVersions`/`s3:DeleteObjectVersion`，按现场策略命名），预检不执行删除试探。历史 KB 缺 `vector_store_id` 时，只用原 KB ID + 当前已核 Milvus 后端 + `kb_{kb_id去连字符}` 定向确认；无法确认时保持 `ORIGINAL_TARGET_UNKNOWN`，不按空库继续。

## 4. 应用并检查

先确认没有遗漏的占位符，再 dry-run 校验权限与 API：

```bash
(
  set -eu
  # 先剔除注释行再查占位符（imagePullSecrets 的注释块中保留示例占位符）
  if grep -RvE '^\s*#' .work/deploy/kb.yaml .work/deploy/secrets.yaml .work/deploy/kb-networkpolicy.yaml | grep -qE '__KB_[A-Z0-9_]+__|__RAG_[A-Z0-9_]+__'; then
    echo 'KB 清单还有未填写的参数（无鉴权项应置为空字符串而非保留占位符）' >&2
    exit 1
  fi
  kubectl --context "$KB_CONTEXT" apply --dry-run=server -f .work/deploy/secrets.yaml
  kubectl --context "$KB_CONTEXT" apply --dry-run=server -f .work/deploy/kb.yaml
  kubectl --context "$KB_CONTEXT" apply --dry-run=server -f .work/deploy/kb-networkpolicy.yaml
)
```

确认检查通过后执行（NetworkPolicy 必须在启用 KB lifecycle 之前生效）：

```bash
kubectl --context "$KB_CONTEXT" apply -f .work/deploy/secrets.yaml
kubectl --context "$KB_CONTEXT" apply -f .work/deploy/kb.yaml
kubectl --context "$KB_CONTEXT" apply -f .work/deploy/kb-networkpolicy.yaml
kubectl --context "$KB_CONTEXT" -n <ns> rollout status deployment/kb-service --timeout=180s
kubectl --context "$KB_CONTEXT" -n <ns> rollout status deployment/rag-engine --timeout=180s
kubectl --context "$KB_CONTEXT" -n <ns> logs deployment/kb-service --tail=100
```

- 探针语义：`startupProbe`（`/health`，60×3s）覆盖启动期连接 PG/Milvus/RustFS/NATS 的耗时；`/readyz` 仅以数据库连接池 + outbox dispatcher + gRPC server 门控流量，NATS / rag-engine / Milvus / RustFS 的不可用是设计内降级，只反映在 `dependencies` 字段。
- 验证数据链路：经 governance 发起一次知识库查询（governance 未接线时先在 governance Deployment 注入 `KB_SERVICE_GRPC_ADDR` 并重启）；确认文档上传后 `parse_status` 由 pending 变为完成（NATS outbox → parse consumer → rag-engine）。
- 更新 ConfigMap 或 Secret 后重启 Deployment 以加载新配置。

## 5. S3-KB-CONTROL lifecycle 网络强制前提

KB lifecycle RPC（`CheckTenantKBDisposition` / `FenceTenantKB` / `DrainTenantKB` / `DisposeTenantKB` / `GetComponentCommand`）当前只做 gRPC metadata 受信身份校验，不提供 mTLS。因此 **部署必须用 NetworkPolicy 把 kb-service 的 gRPC 入口限制为 governance**；否则集群内任意 Pod 都能伪造 `x-ani-actor=governance:tenant-space` 调用 lifecycle。

允许的 kb-service 入站（`kb-networkpolicy.yaml.template`）：

| 端口 | 允许来源 | 用途 |
| --- | --- | --- |
| TCP 50053 | `ani-system` 命名空间中 `app.kubernetes.io/name=ani-governance` 的 Pod | governance 的 KB 业务 RPC 与 lifecycle RPC |
| TCP 8002 | `ani-system` 命名空间中的 Pod | `/health`、`/readyz`、`/metrics` 采集与探针 |

其他入站一律拒绝；`tenant-*` 租户命名空间不匹配任何 `from` 规则。不要为“联调方便”添加第二条允许 tenant 的 ingress。

验证步骤（必须实际执行并留档；未执行或失败不得启用 lifecycle）：

```bash
# 1) 策略已存在，且选择器/端口与 Deployment 一致
kubectl --context "$KB_CONTEXT" -n ani-platform get networkpolicy kb-service -o yaml

# 2) 正例：governance Pod（或带相同 governance label 的临时 Pod）可连 50053
kubectl --context "$KB_CONTEXT" -n ani-system run kb-policy-allow --rm -it --restart=Never \
  --image=<approved-debug-image-with-nc> \
  --labels=app.kubernetes.io/name=ani-governance -- \
  nc -vz -w 3 kb-service.ani-platform.svc.cluster.local 50053

# 3) 反例：tenant-* 命名空间的 Pod 连 50053 必须超时/被拒
kubectl --context "$KB_CONTEXT" -n <tenant-namespace> run kb-policy-deny --rm -it --restart=Never \
  --image=<approved-debug-image-with-nc> -- \
  nc -vz -w 3 kb-service.ani-platform.svc.cluster.local 50053

# 4) 反例：tenant-* 命名空间的 Pod 连 8002 也必须超时/被拒
kubectl --context "$KB_CONTEXT" -n <tenant-namespace> run kb-policy-deny-http --rm -it --restart=Never \
  --image=<approved-debug-image-with-nc> -- \
  nc -vz -w 3 kb-service.ani-platform.svc.cluster.local 8002
```

若正例失败，先核对 governance Pod label、`ani-system` 的 `kubernetes.io/metadata.name` 标签和 NetworkPolicy 的 `metadata.namespace`。若反例成功，说明 CNI 未执行 NetworkPolicy 或策略未生效：**不得启用 KB lifecycle**，也不得用 metadata 校验或一次成功调用替代该结论。

应用后还必须确认 kb-service 的 startup/readiness/liveness 探针仍然通过。kubelet 探针通常由节点发起、不按 Pod 入站策略处理；若现场 CNI 将节点探针也视为 Pod 入站，按该 CNI 的节点探针例外方式处理，不能通过放开 `tenant-*` 或新增任意来源 ingress 解决。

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

数据库准备和版本接管按 [Atlas 部署步骤](../README.md#数据库迁移) 执行。在应用或 Job 启动前，实际迁移 LOGIN 对同一只读材料完成原始 validate → Atlas apply → status，使用独立运行连接核对业务权限。
