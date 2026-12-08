# KB 推理服务契约迁移：升级与回滚

本文描述 kb-service 从「按模型名解析运行时端点」迁移到「按推理服务版本 UUID
解析」的升级步骤。目标版本以 `inference_service_id`（UUID）作为 KB 默认推理
服务、解析优先级与请求主键。

## 1. 变更要点

| 项目 | 升级前 | 升级后 |
| --- | --- | --- |
| 解析入口 | `InferenceEndpointResolver`（`served_model_name` → endpoint） | `inference.v1.InferenceServiceManager/ResolveInternalEndpoint`（`inference_service_id` → base_url + served_model_name + model_version_id） |
| KB 默认模型 | `knowledge_bases.default_inference_service`（模型名）+ `embedding_model` | 新增 `default_chat_service_id` / `default_embedding_service_id`（UUID） |
| 请求字段 | `inference_service_name` | 新增 `chat_service_id` / `embedding_service_id`（UUID）；旧字段保留且优先解析顺序靠后 |
| 传输安全 | 明文 gRPC | mTLS（`INFERENCE_SERVICE_TLS_NAME` + `INFERENCE_MTLS_CERT_DIR`），生产必须配置 |
| 失败语义 | 可能落回默认模型 | 解析失败即失败，不猜版本、不回空地址 |

解析优先级（Query / Query 流式 / Retrieve / 解析消费者 / 重建消费者五入口一致）：

1. 请求显式 UUID（`chat_service_id` / `embedding_service_id`）；
2. 请求旧模型名（`inference_service_name`）经 `kb_inference_service_mapping` 转换；
3. KB 行新列（`default_chat_service_id` / `default_embedding_service_id`）；
4. KB 行旧列模型名（`default_inference_service` / `embedding_model`）经映射表转换；
5. 部署级兜底（`KB_CHAT_SERVICE_ID` / `KB_EMBEDDING_SERVICE_ID`，仅单租户部署）；
6. 以上皆无 → 返回明确错误（`INVALID_ARGUMENT` / `FAILED_PRECONDITION` / 运行失败）。

## 2. 升级前准备

通过 [数据库迁移步骤](../README.md#数据库迁移) 准备角色并完成原始 validate → Atlas apply/status。实际 Atlas 记录至少包含业务版本 015 后，再执行本文回填和新镜像滚动。

1. **确认推理服务已发布对应版本**：每个将使用的 `inference_service_id` 必须已
   在推理控制面发布，且 `ResolveInternalEndpoint` 能返回 `base_url`（含 `/v1`
   后缀）。发布是异步的，刚发布的服务可能短暂 `UNAVAILABLE`——客户端对该码
   自动重试一次（0.5s），之后才判失败。
2. **准备 mTLS 客户端证书**：

   ```bash
   kubectl -n <ns> create secret generic ani-kb-inference-tls \
     --from-file=ca.crt=<CA_DIR>/ca.crt \
     --from-file=tls.crt=<CLIENT_DIR>/tls.crt \
     --from-file=tls.key=<CLIENT_DIR>/tls.key
   ```

   证书 SAN 必须与 `INFERENCE_SERVICE_TLS_NAME` 一致（客户端以
   `grpc.ssl_target_name_override` 校验证书名）。
3. **准备服务版本 UUID 清单**：多租户部署必须按租户+模型名准备映射，供回填工具
   使用（见 §3）。

## 3. 回填旧数据（必须先做）

升级前已存在的 KB 行只有模型名列。新代码在 `resolver` 已配置时要求 UUID，因此
不先回填就升级，旧 KB 上的 Query/解析会以「无法解析」失败（有意：失败即报错）。

```bash
# 1) 预演：只解析不写库，检查报告里的失败项
python scripts/backfill_inference_service_ids.py --dry-run \
  --model-map model-map.json --report backfill-dryrun.json

# 2) 正式回填（逐租户真实解析 → 写新列 + 映射表，并比对 embedding 维度）
python scripts/backfill_inference_service_ids.py \
  --model-map model-map.json --report backfill-report.json
```

`model-map.json`（多租户；`tenant_id` 省略表示对所有租户生效）：

```json
[
  {"tenant_id": "11111111-1111-1111-1111-111111111111",
   "served_model_name": "bge-m3",
   "inference_service_id": "aaaaaaaa-0000-0000-0000-00000000e3d0"},
  {"tenant_id": "11111111-1111-1111-1111-111111111111",
   "served_model_name": "qwen2.5-7b",
   "inference_service_id": "aaaaaaaa-0000-0000-0000-00000000c4a7"}
]
```

工具行为约定：

- **不猜版本**：只解析显式给出的候选 UUID；resolver 返回的 `served_model_name`
  与 KB 旧列不一致时记失败、不写库（否则等于静默换模型）。
- **幂等**：新列已有 UUID 的行只做解析校验，不覆盖。
- **`needs_rebuild`**：新 embedding 服务实测维度与现有 Milvus collection 维度
  不一致时在报告中标出。维度在 collection 建库时固定，**工具不自动重建**，
  需用户确认后显式触发整库重建（`rebuild` 消费者 / governance 重建入口）。
- 报告字段：`processed` / `succeeded` / `failed` / `needs_rebuild` 及明细列表。
  有失败项时退出码为 1。

## 4. 更新部署

1. 在 ConfigMap `ani-kb-config` 增加/更新：

   | 键 | 说明 |
   | --- | --- |
   | `INFERENCE_SERVICE_GRPC_ADDR` | 推理控制面地址 `<host>:<port>` |
   | `INFERENCE_SERVICE_TLS_NAME` | 服务端证书 DNS SAN |
   | `INFERENCE_MTLS_CERT_DIR` | 证书挂载目录（模板默认 `/etc/ani-inference-tls`） |
   | `KB_EMBEDDING_SERVICE_ID` / `KB_CHAT_SERVICE_ID` | 单租户部署兜底 UUID；多租户留空 |
   | `KB_INFERENCE_SELFCHECK_TENANT_ID` | 启动自检租户；留空则跳过自检 |

2. 在 kb-service Deployment 增加 Secret `ani-kb-inference-tls` 的挂载（模板已
   含 `volumeMounts` / `volumes` 片段）。
3. 首次上线**必须先应用 migration 015**（`kb_inference_service_id.sql`：新列 +
   映射表 `kb_inference_service_mapping`），再滚动新镜像。
4. 滚动重启并观察：

   ```bash
   kubectl -n <ns> rollout status deployment/kb-service --timeout=300s
   kubectl -n <ns> logs deployment/kb-service --tail=200 | grep -i inference
   ```

   启动日志中的 `inference self-check` 行：`ok` = 配置的兜底 UUID 可解析；
   `unavailable` = 仅告警不阻断启动（依赖发布状态）；未配置租户则只记 info。

## 5. 回滚

新版写的新列与映射表对旧版镜像不可见，旧版只读 `default_inference_service`
（chat）与 `KB_EMBEDDING_MODEL`（embedding）。

```bash
# 把新 chat 列经映射表回写旧列（旧版镜像据此选模型）
python scripts/backfill_inference_service_ids.py --rollback-rewrite \
  --report rollback-report.json
```

已知缺口（必须在回滚前处理）：

- **embedding 无旧列可回写**：旧版 embedding 模型只来自环境变量
  `KB_EMBEDDING_MODEL`。回滚前须确认该值仍指向期望模型，否则旧版会用错模型。
- **Milvus collection 维度**：若升级期间切换了不同维度的 embedding 服务并已
  重建 collection，回滚到旧模型会因维度不符失败；此时需保留旧 collection 或
  再次重建。
- **推理服务侧**：本迁移不改推理服务代码；回滚只需在 kb-service 侧进行，
  控制面 `ResolveInternalEndpoint` 可继续保留。

## 6. 与真实 Inference 服务的契约差异（联调需确认）

- 当前请求字段为 `inference_service_id`（UUID），按本计划裁决确定；真实
  Inference 服务的请求字段可能是 `model_version_id`。若如此，仅需在
  `app/inference_service/client.py` 的请求构造处做字段映射，不影响上游五入口。
- `ResolveInternalEndpoint` 的响应约定为 `base_url`（必须以 `/v1` 结尾）+
  `served_model_name` + `model_version_id`。真实服务若返回裸 host 或不含
  `/v1` 的路径，客户端会以 `invalid base_url ... must include '/v1'` 明确失败
  （便于尽早暴露契约差异，而不是带着错误地址去调推理）。
