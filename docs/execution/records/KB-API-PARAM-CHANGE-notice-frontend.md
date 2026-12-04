# 协作知会 ⑤ 前端：kb 知识库接口参数变更（模型名/租户 id → 推理服务 UUID / 身份派生）

- **发出**：2026-12-01
- **对象**：前端团队（Console 知识库模块）
- **范围**：仅列**与原接口不一致的参数/类型/取值约束**。上传三步流、路由清单等结构未变，已按此前知会完成的改造无需重做。
- **契约真源**：
  - [kb_http.go](../../../../ani-governance/app/admin/service/internal/server/kb_http.go)（REST 路由、请求解码、响应 JSON）
  - [kb_service.proto](../../proto/kb/v1/kb_service.proto)（字段语义、枚举、deprecated 标记）
  - [kb_client.go](../../../../ani-governance/app/admin/service/internal/data/kb_client.go)（错误码映射）

---

## 0. 一句话概括

旧接口由前端传 **租户 id** 和 **模型名**；新接口**不再传租户**（服务端从登录态派生），**模型名改为推理服务版本 UUID**，另外新增了幂等键必填、请求体上限、未知字段拒绝等硬约束。

---

## 1. 字段级变更对照

### 1.1 租户 / 身份（全接口适用）

| 项 | 旧 | 新 |
|---|---|---|
| `tenant_id` | 前端在 body 或 query 里传 | **删除该字段**。服务端从 `Authorization` 对应的登录身份派生租户 UUID |
| 内部身份头 | 前端可能透传 `X-Ani-Tenant-Id` / `X-Tenant-Id` / `X-Ani-Actor` / `X-Ani-Request-Id` / `X-Resource-Tenant-Id` | **一个都不能带**，出现任一即 **400** |
| `Authorization` | — | 必需，`Bearer <access_token>`，缺失或失效 **401** |

> `POST /knowledge-bases` 是用标准 JSON 严格解码的，**多传 `tenant_id` 会直接 400**（未知字段）。其余写接口 body 也拒绝未知字段。

### 1.2 推理服务选择（核心变更）

| 接口 | 旧字段 | 新字段 | 说明 |
|---|---|---|---|
| `POST /knowledge-bases`（创建） | `default_inference_service: "qwen3-cpu-verify"`（模型名） | `default_chat_service_id`、`default_embedding_service_id`（**服务版本 UUID**） | 旧字段仍可传但已 deprecated，服务端会做一次模型名映射；**新代码请只传 UUID** |
| `PUT /knowledge-bases/{kb_id}`（更新） | — | `default_chat_service_id`、`default_embedding_service_id` | 空串 = 保持原值；**无法用空串清空**已设置的 UUID |
| `POST /{kb_id}/query` | `inference_service_name`（模型名） | `chat_service_id`、`embedding_service_id`（UUID） | 旧字段 deprecated |
| `GET /{kb_id}/query/stream` | `?inference_service_name=` | `?chat_service_id=`、`?embedding_service_id=` | 同上 |
| `GET /{kb_id}` 等返回的 KB 对象 | 只有 `default_inference_service` | 新增 `default_chat_service_id`、`default_embedding_service_id` | 两个新字段为新增，旧字段保留（可能为空串） |

取值来源：推理控制面的「服务版本」列表，**不是模型名**。示例（47 环境已验证）：

```
default_chat_service_id      = d3c09bfb-f356-428d-adff-a77723e713a9
default_embedding_service_id = f1d723db-8816-41b3-8829-98ed6849a0ff
```

不传时回落到部署侧 `KB_CHAT_SERVICE_ID` / `KB_EMBEDDING_SERVICE_ID`（仅单租户兜底）；多租户必须显式传。

### 1.3 幂等键（新增必填）

| 项 | 旧 | 新 |
|---|---|---|
| `idempotency_key` | 无 / 可选 | **几乎所有写接口必填**，且必须是合法 **UUID**，否则 400 |

适用：创建 KB、更新 KB、更新配置、更新权限、上传第 1 步、上传第 3 步、问答、重新解析、重建。
不适用：三个 DELETE（删 KB / 删文档 / 删会话）与 SSE（服务端自生成）。

要求：同一操作重试时**复用同一个 key**，不要每次生成新的。

### 1.4 上传（仅字段层面变化）

| 项 | 旧 | 新 |
|---|---|---|
| 第 3 步路径 | 旧知会文档建议 `POST .../documents/{doc_id}/complete` | **仍为 `POST .../documents/{doc_id}/notify-uploaded`**（handler 内部调用 `CompleteDocumentUpload`，路径名沿用旧名）。若已按旧知会改成 `/complete`，**请改回**，否则 404 |
| 第 3 步 `storage_path` | 旧 body 里带 `storage_path` | **删除该字段**（服务端自派生 `{kb_id}/{doc_id}`），传了即 **400** |
| 第 3 步必填项 | 较少 | `idempotency_key`（UUID）、`file_name`、`file_type` 三者必填 |
| 第 1 步响应 `storage_path` | — | 仍会返回，但**仅用于展示/日志，不要回传**给第 3 步 |
| 第 3 步响应 | — | **202** `{"task_id","task_type","status"}` |

### 1.5 列表分页参数

| 项 | 旧 | 新 |
|---|---|---|
| 分页方式 | `offset` / `page` 等 | `limit` + `cursor`（游标，不透明白字符串） |
| `limit` | 任意 | **1–100 整数**，越界或非数字 → **400** |
| `cursor` | 前端拼装 | **只原样回传**响应里的 `next_cursor`，不要自己解析或构造；非法 → 400 |
| `next_cursor` | — | `""` 表示最后一页 |

默认值：KB/文档/审计/引用/会话列表 20，分块 50，会话消息 100。

### 1.6 请求体与类型严格度

| 项 | 约束 |
|---|---|
| body 上限 | **128 KiB（131072 字节）**，超出 400 |
| Content-Type | 非空 body 必须 `application/json`，否则 400 |
| 未知字段 | 一律拒绝（严格模式）→ 400。**不要透传旧结构里的字段** |
| 数字字段类型 | `chunk_size` / `top_k` / `file_size_bytes` 等必须是**数字**，传 `"1024"` 会 400 |
| 字段风格 | `POST /knowledge-bases` **只认 snake_case**；其余写接口 snake_case / camelCase 均可 |
| 响应风格 | 统一 snake_case |

### 1.7 响应字段的其他变化

| 项 | 变化 |
|---|---|
| 时间字段 | 统一 RFC3339 UTC；**无值时是 `""`**（不是 `null`，也不是 `1970-01-01T00:00:00Z`） |
| KB 对象 | 新增 `default_chat_service_id`、`default_embedding_service_id` |
| 文档对象 | `custom_metadata` 是 **JSON 字符串**（需二次 `JSON.parse`），不是对象 |
| 分块对象 | `custom_metadata` 是 **JSON 对象**（与文档对象不同） |
| 审计日志 | `actor_user_id`、`error_code`、`error_msg` 可能为 **`null`** |
| `PUT /{kb_id}/config` 响应 | **展平**：六个配置字段平铺 + 可空 `rebuild_task`（触发重建时才出现） |

### 1.8 错误响应体

```json
{
  "code": 400,
  "reason": "KB_BAD_REQUEST",
  "message": "idempotency_key must be a uuid",
  "metadata": { "trace_id": "f625afa30c422cc4efde6ee1744d495d" }
}
```

| HTTP | reason |
|---|---|
| 400 | `KB_BAD_REQUEST` |
| 401 | `KB_UNAUTHORIZED` |
| 403 | `KB_FORBIDDEN` |
| 404 | `KB_NOT_FOUND` |
| 409 | `KB_CONFLICT`（KB 正在 `rebuilding`、上传对象不存在/为空、文件超 100MB） |
| 500 | `KB_INTERNAL` |
| 503 | `KB_UNAVAILABLE` / `KB_NOT_IMPLEMENTED` |
| 504 | `KB_DEADLINE_EXCEEDED`（读 5s / 写 10s / 问答 180s） |

---

## 2. 变更后的请求示例（只列字段有变的）

### 2.1 创建 KB（201）

```jsonc
POST /api/v1/svc/knowledge-bases
{
  "idempotency_key": "6f2b4c1e-8d3a-4f5b-9c7e-1a2b3c4d5e6f",   // 必填 UUID
  "name": "产品手册",                                             // 必填
  "description": "",
  "embedding_model": "bge-small-zh-verify",
  "chunk_size": 1024,                                             // 数字，不能是字符串
  "top_k": 5,
  "score_threshold": 0.3,
  "retrieval_mode": "hybrid",
  "default_chat_service_id": "d3c09bfb-f356-428d-adff-a77723e713a9",
  "default_embedding_service_id": "f1d723db-8816-41b3-8829-98ed6849a0ff"
}
```

> 无 `tenant_id`；字段全 snake_case；多任何字段 → 400。

### 2.2 更新 KB（200）

```jsonc
PUT /api/v1/svc/knowledge-bases/{kb_id}
{
  "idempotency_key": "uuid",
  "name": "产品手册 v2",              // 空串 = 不改
  "description": "",
  "default_chat_service_id": "",
  "default_embedding_service_id": ""
}
```

> 只接受这 5 个字段。改 `embedding_model` / `chunk_size` 请走 `PUT /{kb_id}/config`。

### 2.3 同步问答（200）

```jsonc
POST /api/v1/svc/knowledge-bases/{kb_id}/query
{
  "idempotency_key": "uuid",
  "question": "怎么部署？",
  "session_id": "",
  "top_k": 5,
  "score_threshold": 0.3,
  "retrieval_mode": "hybrid",
  "chat_service_id": "d3c09bfb-f356-428d-adff-a77723e713a9",
  "embedding_service_id": "f1d723db-8816-41b3-8829-98ed6849a0ff"
}
```

### 2.4 流式问答（SSE）

```
GET /api/v1/svc/knowledge-bases/{kb_id}/query/stream
    ?question=怎么部署？            // 必填，≤2000 字符
    &session_id=
    &top_k=5                        // 1–20，越界静默回落 5
    &score_threshold=0.3
    &retrieval_mode=hybrid
    &chat_service_id=d3c09bfb-...
    &embedding_service_id=f1d723db-...
```

### 2.5 上传第 3 步（202）

```jsonc
POST /api/v1/svc/knowledge-bases/{kb_id}/documents/{doc_id}/notify-uploaded
{
  "idempotency_key": "uuid",          // 必填
  "file_name": "手册.pdf",             // 必填
  "file_type": "pdf",                 // 必填
  "checksum_sha256": "",
  "custom_metadata": "{\"dept\":\"rd\"}"   // JSON 字符串，≤64KB
  // 不要传 storage_path / tenant_id
}
```

---

## 3. 取值枚举与上限（前端做前置校验用）

| 字段 | 取值 |
|---|---|
| `file_type` | `pdf` \| `docx` \| `xlsx` \| `pptx` \| `md` \| `txt` |
| `retrieval_mode` | `vector` \| `hybrid`（默认） \| `keyword` |
| KB `status` | `active` \| `rebuilding` \| `deleted` |
| 文档 `parse_status` | `pending` \| `parsing` \| `indexing` \| `ready` \| `failed` |
| `chunk_type` | `child` \| `parent` \| `doc_summary` |
| 会话消息 `role` | `user` \| `assistant` |
| SSE `error.code` | `BAD_REQUEST` \| `UNAUTHORIZED` \| `KB_NOT_FOUND` \| `INFERENCE_UNAVAILABLE` \| `RETRIEVE_FAILED` \| `STREAM_INTERRUPTED` |

| 限制 | 值 |
|---|---|
| 单文件大小 | **100 MB**（104857600 字节），超限第 3 步返回 409 |
| 预签名 PUT 有效期 | **15 分钟**（900s），过期需回到第 1 步重取 |
| `limit` | 1–100 |
| 流式 `question` 长度 | ≤ 2000 字符 |
| 流式 `top_k` | 1–20 |
| `custom_metadata` | ≤ 64 KiB |
| 请求体 | ≤ 128 KiB |

---

## 4. 需要前端做的（增量改造）

- [ ] 移除所有请求里的 `tenant_id`（body / query 都要清），并确认拦截器不再注入 `X-Ani-*` / `X-Tenant-Id` 等 5 个头。
- [ ] KB 创建/编辑表单的「推理模型」下拉从**模型名**改为**推理服务版本 UUID**，落到 `default_chat_service_id` / `default_embedding_service_id`。
- [ ] 问答请求（同步 + 流式）改传 `chat_service_id` / `embedding_service_id`，停用 `inference_service_name`。
- [ ] 所有写请求补 `idempotency_key`（UUID），并保证重试复用同一个值。
- [ ] 上传第 3 步：确认路径是 `/notify-uploaded`（若已改成 `/complete`，改回），并从 body 移除 `storage_path`。
- [ ] 列表页分页参数统一为 `limit`（≤100）+ `next_cursor` 原样回传。
- [ ] 请求体去掉旧结构的多余字段（严格模式会 400）；数字字段不要传字符串。
- [ ] 错误处理改为读 `{code, reason, message, metadata.trace_id}`，并把 `trace_id` 显示在错误详情里。
- [ ] 时间字段按 UTC 解析、展示时转本地；空值按 `""` 兼容（不要只判 `null`）。
- [ ] 文档 `custom_metadata` 按 JSON 字符串做二次解析（分块对象是对象，别混用）。

---

## 5. 联调前自查（这些错误 90% 来自参数）

| 现象 | 大概率原因 |
|---|---|
| 400 `unknown field` | 传了 `tenant_id` / `storage_path` 等已删除字段 |
| 400 `idempotency_key is required` / `must be a uuid` | 没传或传了非 UUID |
| 400 无明确 message | body 超 128KiB / 非 `application/json` / 数字传成字符串 |
| 400 `invalid knowledge base request` | `limit` 越界、`cursor` 非法、非法 UUID 路径参数 |
| 401 | 未带 `Authorization`，或用了原生 `EventSource`（无法带 header） |
| 404 | 调了 `/complete`；或 KB/文档 UUID 不存在 |
| 409 | KB 处于 `rebuilding`；或 PUT 未成功就调了 notify；或文件 >100MB |
| 503 `KB_NOT_IMPLEMENTED` | 前后端/服务版本不匹配（旧路由打到新服务） |

---

## 6. 验收基线（47 环境，2026-12-01 实测）

创建 201 → 取 URL 200 → 直传 200 → `notify-uploaded` 202 → `pending→indexing→ready` → 问答 200 → 删除 204；无 token 401、不存在 UUID 404、`cursor=abc` 400、身份头注入 400、`status=bogus` 400。

---

## 回执记录

| 日期 | 回执方 | 结论 |
|---|---|---|
| 2026-12-01 | — | 知会发出，待前端确认改造窗口 |
