# 文档上传预签名统一地址前缀说明（2026-11-26）

> 要求：kb-service 的文档上传预签名**统一按
> `https://ani-rustfs-svc.ani-platform:9000` 地址前缀签发**。
> 本文档说明该要求的落地机制、配置、验证与注意事项；部署配置明细见
> [deployment-guide.md](deployment-guide.md)，机制细节见
> [storage-ops.md](storage-ops.md) §3。

## 1. 签名链路与要求落点

上传三步流（ADR §D1）中第一步由 kb-service 签发预签名 PUT：

```
前端 → Gateway → kb-service GetDocumentUploadURL
       → RustfsObjectStore.presigned_put_object（public client）
       → 返回 upload_url（前端直传 RustFS）
```

- 签名 host 取自 `RUSTFS_PUBLIC_ENDPOINT`（`app/core/config.py`
  `rustfs_public_endpoint`，旧键 `MINIO_PUBLIC_ENDPOINT` 经 AliasChoices 兼容）；
- URL scheme（http/https）由 `RUSTFS_SECURE` 决定；
- 为空串时 fallback 内网 `RUSTFS_ENDPOINT`（仅限单节点/dev，部署环境不得依赖）。

因此满足要求只需两条配置同时生效：

```yaml
RUSTFS_PUBLIC_ENDPOINT: ani-rustfs-svc.ani-platform:9000
RUSTFS_SECURE: "true"
```

签发结果形如
`https://ani-rustfs-svc.ani-platform:9000/ani-kb-docs/{kb_id}/{doc_id}?X-Amz-...`。

## 2. 影响范围

| 签发路径 | 视角 | 签名前缀 |
|---|---|---|
| `GetDocumentUploadURL`（上传 presign PUT） | public client | `https://ani-rustfs-svc.ani-platform:9000`（本次要求） |
| `GetObjectURL`（前端取用图片产物 presign GET） | public client | 同上（与上传同前缀） |
| 解析期下载正本 presign GET（rag-engine） | internal client | `RUSTFS_ENDPOINT`（集群内直连，不在本要求范围） |
| stat / put / remove（kb 进程直连） | internal client | 直连地址，不产生签名 URL |

## 3. 本次变更清单

| 文件 | 变更 |
|---|---|
| `.env.example` | RustFS 段统一为 `ani-rustfs-svc.ani-platform:9000` + `RUSTFS_SECURE=true`，附 dev 回退说明 |
| `docs/runbook/deployment-guide.md` | 环境变量块与注意事项 ③：由 NodePort 对外地址改为统一签名前缀 |
| `docs/runbook/storage-ops.md` | §0 拓扑表与 §3 双视角说明同步统一前缀 |
| `app/core/config.py` | `rustfs_public_endpoint` 字段注释记录部署约定 |

生产代码零改动——签名前缀由配置承载，代码保持双视角配置驱动设计。

## 4. 验证方法

```bash
# 1. 调用 GetUploadURL（经 governance REST 或 gRPC），检查 upload_url 前缀
#    期望: https://ani-rustfs-svc.ani-platform:9000/ani-kb-docs/...
# 2. 过期/越权语义不变（D1 专项：TTL 过期 403、key 越权 409）。
```

## 5. 注意事项

1. **TLS 证书 SAN**：RustFS HTTPS 证书由 cert-manager 自签 CA 签发，需覆盖
   `ani-rustfs-svc.ani-platform`；kb-service 容器挂 `ani-root-ca` 并设
   `SSL_CERT_FILE`（deployment-guide 注意事项 ④）。
2. **DNS 可达**：该地址需在浏览器侧可解析（签名前缀替代了旧 NodePort 暴露方案，
   RustFS svc 无需加 NodePort）。
3. **SigV4 Host 头**：前端经代理转发时 `changeOrigin` 后 Host 头必须与签名
   host 一致，否则 SigV4 校验失败（403）。
4. **镜像 tag**：部署节点 `imagePullPolicy: IfNotPresent`，更新必须换新 tag，
   不复用已有 tag。
