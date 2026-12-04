# 知识库（KB）服务部署指南

> 适用版本：kb-service / rag-engine `kb-20261124b`（含 Milvus drop→create 竞态修复），
> governance `kb-timeout-20261124`（含 KB 路由 + HTTP 超时修复）。
> 迁移脚本：`migrations/000-014`（9 张表）。种子 SQL 见
> `ani-governance/scripts/ops/sql/register-kb-svc-permissions.sql`。

---

## 一、组件清单（部署一个 KB 环境需要什么）

| 组件 | 说明 | 必需性 |
|---|---|---|
| **kb-service** | KB 主服务，HTTP :8002（`/readyz`）+ gRPC :50053 | 必需 |
| **rag-engine** | 解析/Embed/Generate 引擎，gRPC :50052 | 必需 |
| **inference-service** | 推理控制面，实现 `inference.v1.InferenceServiceManager/ResolveInternalEndpoint`：按推理服务版本 UUID 解析该租户的运行地址；kb 侧经 mTLS 调用 | 必需 |
| **governance** | 控制面，KB REST API 由它转发到 kb-service gRPC | 必需（需含 KB 路由的镜像） |
| **PostgreSQL** | kb 业务库（kb_lab / kb_p4test），账号 `ani_app_user` | 必需 |
| **Milvus** | 向量库（kb-service 直连 `:19530`，不经 Core） | 必需 |
| **S3 兼容对象存储** | RustFS（S3 兼容，kb 客户端用 minio SDK），`:9000`，存原始文档与解析产物 | 必需 |
| **Valkey** | 多轮会话 history（redis 协议兼容） | 必需 |
| **NATS** | rebuild 消费者事件（`KB_REBUILD_CONSUMER_ENABLED=true` 时） | 可选（无 NATS 时置 false） |
| **模型服务** | embedding（如 qwen3-embedding-0.6b）+ LLM（如 qwen3-0.6b），OpenAI 兼容 `/v1` | 必需（CPU vLLM 亦可，注意吞吐） |

**命名空间约定**：中间件一般在 `ani-platform`，governance 在 `ani-system`，KB 组件在 `ani-kb-lab`（可自定义）。

## 二、数据库准备

1. 建库 + 应用用户：

```sql
CREATE DATABASE kb_lab;
CREATE USER ani_app_user WITH PASSWORD '<密码>';
GRANT ALL PRIVILEGES ON DATABASE kb_lab TO ani_app_user;
```

2. 迁移：`psql -d kb_lab -f migrations/000-...sql` 依序跑 `000` 到 `015`（共 9 张表 +
   `kb_inference_service_mapping` 映射表）。
3. 种子（governance 侧）：执行 `register-kb-svc-permissions.sql`（psql 变量
   `tenant_id` / `role_id` / `module=MODEL`，advisory lock 71919004）—— 注册
   KBService 的 24 条 API 权限、`kb:knowledge:read/write` 权限并绑定到角色。
4. 登录账号：governance 的 `sys_user_credentials` 中 admin 的 hash 需可登录
   （可从已有环境拷贝 bcrypt hash）。

## 三、镜像构建与分发

- 构建机（如 10.10.1.67，buildah）：

```bash
buildah bud --isolation chroot --layers -t ani-governance:<TAG> .          # governance
buildah bud --isolation chroot --layers -t kb-service:<TAG> .              # kb-service
buildah bud --isolation chroot --layers -t rag-engine:<TAG> .              # rag-engine
```

- 分发（目标集群节点或中转）：

```bash
buildah push --creds 'admin:<harbor密码>' --tls-verify=false ani-governance:<TAG> docker://<harbor>/ani-gpu-platform/ani-governance:<TAG>
# 或节点上 skopeo copy --src-tls-verify=false --dest-tls-verify=false docker://src docker://dst
```

**注意**：
- kb-service 构建上下文在 Windows 侧打包过的话，先确认 `relpath` 反斜杠问题已修（p4upload.py 已修）。
- skopeo/buildah 在目标节点不一定预装（服务器重启后 apt 装的工具仍在，但精简节点只有 ctr/crictl）；ctr push 需要 content store 完整，跨仓库拷贝优先用 skopeo/buildah。
- 推送新 tag 时避免与节点上已有的 `imagePullPolicy: IfNotPresent` 缓存撞 tag —— 换新 tag 名（如 `kb-20261124c`）而不是复用。

## 四、k8s 部署与配置

### kb-service 环境变量（核心）

```yaml
DATABASE_URL: postgresql://ani_app_user:<密码>@postgresql.ani-platform.svc.cluster.local:5432/kb_lab
RAG_ENGINE_GRPC_ADDR: rag-engine.ani-kb-lab.svc.cluster.local:50052
MILVUS_ADDR: ani-milvus.ani-platform.svc.cluster.local:19530
MILVUS_TIMEOUT: "10.0"
RUSTFS_ENDPOINT: ani-rustfs-svc.ani-platform:9000                     # 旧名 MINIO_ENDPOINT 仍兼容
RUSTFS_ACCESS_KEY / RUSTFS_SECRET_KEY / RUSTFS_SECURE: "true" / RUSTFS_BUCKET: ani-kb-docs   # 旧名 MINIO_* 仍兼容
RUSTFS_PUBLIC_ENDPOINT: ani-rustfs-svc.ani-platform:9000   # 文档上传签名统一前缀 https://ani-rustfs-svc.ani-platform:9000（旧名 MINIO_PUBLIC_ENDPOINT 仍兼容）
INFERENCE_SERVICE_GRPC_ADDR: ani-inference-grpc.ani-system.svc.cluster.local:19090
INFERENCE_SERVICE_TLS_NAME: ani-inference.ani.internal   # 服务端证书 DNS SAN（ssl_target_name_override）
INFERENCE_MTLS_CERT_DIR: /etc/ani-inference-tls          # 挂载 Secret ani-kb-inference-tls（ca.crt/tls.crt/tls.key）；留空=明文，仅限开发
KB_EMBEDDING_SERVICE_ID: <embedding 版本 UUID>            # 仅单租户部署兜底；多租户留空
KB_CHAT_SERVICE_ID: <chat 版本 UUID>                      # 仅单租户部署兜底；多租户留空
KB_INFERENCE_SELFCHECK_TENANT_ID: <租户 UUID>             # 启动自检租户；留空跳过
SSL_CERT_FILE: /etc/ani-ca/ca.crt                   # 挂载自签 CA（rustfs/milvus HTTPS）
NATS_URL: nats://<token>@nats.ani-platform.svc.cluster.local:4222
VALKEY_URL: redis://:<密码>@valkey.ani-platform.svc.cluster.local:6379/0   # 旧名 REDIS_URL 仍兼容；scheme 保留 redis://
KB_EMBEDDING_MODEL: <embedding served-model 名>
KB_REBUILD_CONSUMER_ENABLED: "true"                 # 无 NATS 时改 false
LOG_LEVEL: INFO
```

> 旧模型名 → 版本 UUID 的升级与回填步骤见
> [deploy/kubernetes/UPGRADE.md](../../deploy/kubernetes/UPGRADE.md)。

### rag-engine 环境变量

```yaml
RAG_EMBEDDING_MODEL: <embedding served-model 名>
GRPC_BIND_ADDR: "[::]:50052"
SSL_CERT_FILE: /etc/ani-ca/ca.crt
```

### 暴露端口

- kb-service HTTP 调试用 NodePort（如 `8002:30802`）；
- governance HTTP 走 console nginx（NodePort 30080 → /api → governance）或 governance 直连 NodePort（如 `7788:30085`）。

## 五、注意事项（踩坑实录）

1. **Milvus drop→create 竞态（已修复，必须用 kb-20261124b+ 镜像）**：
   旧版 `recreate_collection` 在 drop 后立刻 create，list_collections 会短暂为空，
   insert 报 `can't find collection`。修复版加了 drop 落定轮询（50×0.2s）与 create
   持久化确认。**旧 tag（如 p4test 早期构建）有此 bug，不要复用。**
2. **governance HTTP 全局超时**：Kratos REST server 的 `timeout`（配置里可能仅 10s）
   会把 KB 的 query / query/stream 路由掐断 → query 精确 10s 返回
   `KB_DEADLINE_EXCEEDED`、SSE 10s 无帧。修复在 `instance_timeout.go`：KB query
   给 190s 预算、query/stream SSE 用 `context.WithCancel`（镜像 kb-timeout-20261124+）。
3. **文档上传统一签名前缀（浏览器直传）**：预签名 URL 的 host 取自
   `RUSTFS_PUBLIC_ENDPOINT`，文档上传统一按 `https://ani-rustfs-svc.ani-platform:9000`
   地址前缀签名——kb-service 必配
   `RUSTFS_PUBLIC_ENDPOINT=ani-rustfs-svc.ani-platform:9000` 且 `RUSTFS_SECURE=true`
   （签名 URL 为 https scheme）。RustFS svc 仅 ClusterIP（S3 :9000 / console :9001，
   **无 NodePort**），无需额外 NodePort 暴露；该地址需集群内外均可解析，且与
   RustFS HTTPS 证书 SAN 匹配（证书由 cert-manager 自签 CA 签发，见注意事项 ④）。
   前端经代理转发时 `changeOrigin` 后 Host 头一致才能通过 SigV4 校验。
   前端配套改动见 `ani-console/docs/kb-upload-fix-frontend-notes.md`。
4. **S3 自签证书**：RustFS HTTPS 证书由 cert-manager 自签 CA 签发，kb-service
   容器需挂 CA（secret `ani-root-ca`，cert-manager ns 提取）并设 `SSL_CERT_FILE`。
   建 bucket 用 Python minio 客户端时要 `urllib3.PoolManager(ca_certs=...)`。
5. **rag-engine 预算常量**（CPU 模型必须了解）：
   `GENERATE_TOTAL_BUDGET_SECONDS=110`（只管 refine 轮之间）、`LLM_TIMEOUT_SECONDS=120`
   （第一轮 openai client timeout）、kb-service 客户端 timeout 240s（GenerateStream 无
   deadline）、governance `kbQueryTimeout=180s`。CPU vLLM ~0.3-0.5 tok/s 时，一轮
   生成 110-140s 是常态：预算不匹配会表现为 query 503/SSE 无 done 帧 —— 这是容量
   问题不是代码问题。
6. **多轮历史双写**：gRPC server.Query 会把当前轮 user 消息写 Valkey 后再取
   history（含当前轮），Generate RPC 又追加 question —— 当前轮出现两次是刻意
   复刻 legacy 行为，不要"修"。
7. **容器内双 loop**：kb-service 是 uvicorn loop + 专用 gRPC loop 双 loop 结构，
   `AsyncMilvusClient` 按 running loop 分池，单例共享即可，不要跨 loop 复用 channel。
8. **脚本规范**：Windows 下 Write 工具写 .sh 是 LF（可用），PowerShell
   `Set-Content`/直接传 JSON 给 curl.exe 会引号剥离/CRLF（不可用）；复杂命令一律
   写成 .sh 文件上传执行。服务器日志时区：kubectl 日志与容器内 `datetime.now()`
   可能差 8h，对时间线时先校准。
9. **凭据与网络**：harbor admin 密码与各集群不同；`registry.ani.internal.local`
   类 KubeKey 内置 registry 是匿名 pull+push（443）；服务器重启后 apt 装的工具
   仍在、但被重新 apply 的 manifest 会覆盖手动 patch（NodePort/env/镜像都会被冲掉，
   重启后务必核查）。

## 六、部署后验证

```bash
# 1. kb-service 就绪（pod 内或 NodePort）
curl http://<kb-service>:8002/readyz        # 期望 200

# 2. governance KB 路由
TOKEN=$(curl -sS -X POST http://<console>:30080/api/v1/auth/password/login \
  -H 'Content-Type: application/json' \
  -d '{"tenant_name":"tenant-a","username":"admin","password":"Correct@123"}' \
  | python3 -c "import json,sys;print(json.load(sys.stdin)['access_token'])")
curl -sS http://<console>:30080/api/v1/svc/knowledge-bases?limit=5 \
  -H "Authorization: Bearer $TOKEN"          # 期望 200 且 items 有值（404=governance 镜像无 KB 路由）

# 3. 端到端：创建 KB → 上传 → notify → parse ready → query / SSE
#    完整脚本参考 .run/e2e66_final.sh（create/upload/notify/parse/query/SSE 全链路）
```

**判定标准**：链路各环节 HTTP 200/201/202、parse 最终 ready、SSE 有 token 帧输出
即部署成功；LLM 生成慢/超预算属模型容量问题，与部署无关。

## 七、当前已知部署状态（2026-11-25）

| 环境 | 组件 | 版本 | 状态 |
|---|---|---|---|
| 10.10.1.66（旧集群） | kb-service / inference-service | kb-20261124b | 已升级 ✓ |
| 10.10.1.66（旧集群） | rag-engine | p4test（= 当前代码） | ✓ |
| 10.10.1.66（旧集群） | governance | kb-timeout-20261124 | 已升级 ✓（KB 路由恢复，kb-list 200） |
| 192.168.102.66 | 全套（含 kb-timeout 修复） | — | **被 11-25 凌晨的重新部署覆盖**，governance 现为官方 1.6.1-beta.2（无 KB 路由）、`ani-kb-lab` ns 已被删除，需按本指南重部署 |
