# proto 契约固化（KB-SPLIT-P2 / issue #060）

> 本文件是 kb-service 拆分事务中 proto 契约的落地说明：proto 源单一真源、三份生成物复制点的 pin 约定、
> Python 代码生成命令与版本锁定、D2/D3 边界。执行期权威裁定见 [ADR 0001](../adr/0001-split-kb-from-core.md)
> §四 #7、§五-阶段2、§D2、§D3。冲突时以 ADR 为准，本文件随之修订。

## 1. 契约边界（ADR §五-阶段2）

| 方向 | 契约 | 归属 |
|---|---|---|
| 对上（前端/Gateway） | `kb.v1`（`kb_service.proto`）+ `common.v1`（`common.proto`） | **归 kb 仓库**；拆分后由 kb-service 持有源与生成 |
| 对 rag-engine | `rag.v1`（`rag.proto`：Parse/Embed/Generate/GenerateStream） | 与 rag-engine **共同 pin 同一版本**（两侧源 byte-identical） |
| 对 inference-service（内部直连） | `inference.v1`（`inference_service.proto`：`InferenceServiceManager/ResolveInternalEndpoint`） | 真源在 Inference 仓；本仓保留副本用于生成客户端桩，见 §6 |
| 对 Core | 无 | **无调用即无契约**（D3），见 §5 |

**阶段边界**：`app/generated/` 散复制件的**删除**属阶段 5（ADR §五-阶段5 不带入清单）；阶段 2 只做
契约化与 pin 分发，本批次**不删除**任何生成物，`app/generated/`（kb.v1 + common.v1）与
`app/rag_engine/rag_pb2*`（rag.v1）保持 tracked 可用。

## 2. 单一真源与 pin 约定

kb-service 侧 proto 源是拆分事务的**单一真源**（RAG-SPLIT-P2A / issue-005 起路径按独立仓仓根书写）：

```
proto/kb/v1/kb_service.proto     # kb.v1（对上）
proto/common/v1/common.proto     # common.v1（对上）
proto/rag/v1/rag.proto           # rag.v1（对 rag-engine）
proto/inference/v1/inference_service.proto  # inference.v1（对 inference-service 内部直连）
```

对应镜像（必须与上表逐字节一致，由 `tests/test_proto_contract.py` 断言）：

| 契约 | 镜像位置 | 检出形态 |
|---|---|---|
| `kb.v1`、`common.v1` | `api/proto/kb/v1/kb_service.proto`、`api/proto/common/v1/common.proto`（Go 侧契约源，位于 ANI monorepo） | 跨仓：镜像不在本仓库时该组 `pytest.skip` |
| `rag.v1` | `rag-engine/app/grpc/rag.proto`（rag-engine 侧源，**同仓** `rag-engine/`） | 同仓：缺失即失败（RAG-SPLIT-P2A / issue-005） |
| `inference.v1` | `api/proto/inference/v1/inference_service.proto`（Inference 仓契约源；本仓副本仅用于生成客户端桩，`inference.v1.InferenceServiceManager`） | 跨仓：镜像不在本仓库时该组 `pytest.skip` |

> `_PIN` 中 `rag.v1` 镜像自 RAG-SPLIT-P2A 起为同仓相对路径（`<仓根>/rag-engine/app/grpc/rag.proto`），
> 不再经 `_resolve_repo_root()` 解析并排 ANI 检出；剩余三组（kb/common/inference）保持跨仓 skip 语义。

**pin = 两侧源 byte-identical（sha256 一致）**。任一侧修改必须同步另一侧，否则契约测试失败。
同意变更流程：改 kb-service 侧源 → 同步镜像 → 重新生成生成物（§3）→ 双侧契约测试通过。

快照基线（`68bf198f`）固定时的 sha256：

| 源 | sha256 |
|---|---|
| `kb/v1/kb_service.proto` | `B4C079D50C23E5A108B3637517F6F54EB044F7B6C9525B01D60F07AFAEB4B6B2` |
| `common/v1/common.proto` | `5FB40A5572A62AA0B38F51BAA0436216EA3327D062BEA69A0C92CD2CB316BC43` |
| `rag/v1/rag.proto` | `CEB710F953347ADA31CAA52E9F56F1FA8C614FC528D4B5853110A4AB3C75C581` |

> sha256 仅作快照登记；契约测试断言「两侧逐字节一致」，不硬编码哈希（避免每次合法变更都改测试）。

## 3. Python 代码生成命令

### 3.1 版本锁定（requirements.txt 已钉死）

```
grpcio==1.83.0
grpcio-tools==1.83.0
protobuf==7.35.1
```

生成物头部标注 `Protobuf Python Version: 7.35.1`，`*_pb2_grpc.py` 标注
`GRPC_GENERATED_VERSION = '1.83.0'`。**升级任一依赖须同步重生成全部生成物**，否则运行时
`ValidateProtobufRuntimeVersion` / gRPC 版本门禁会拒绝加载。

### 3.2 生成命令

在仓库根（独立仓 `ani-kb-service/`）目录下（`python` 为锁定版本的解释器，如服务 `.venv`）：

```bash
# kb.v1 + common.v1 → app/generated/
python -m grpc_tools.protoc \
  -I proto \
  --python_out=app/generated --pyi_out=app/generated --grpc_python_out=app/generated \
  proto/kb/v1/kb_service.proto proto/common/v1/common.proto

# rag.v1 → app/rag_engine/
python -m grpc_tools.protoc \
  -I proto/rag/v1 \
  --python_out=app/rag_engine --pyi_out=app/rag_engine --grpc_python_out=app/rag_engine \
  proto/rag/v1/rag.proto

# inference.v1 → app/generated/
python -m grpc_tools.protoc \
  -I proto \
  --python_out=app/generated --pyi_out=app/generated --grpc_python_out=app/generated \
  proto/inference/v1/inference_service.proto
```

`-I proto` 使 `common/v1/common.proto` 以 `from common.v1 import common_pb2` 形式生成
（kb/common 生成物为**包内绝对导入**）；`inference.v1` 同样以 `-I proto` 生成
（`from inference.v1 import ...`，生成物落点 `app/generated/inference/v1/`——目录跟随
文件路径）；`rag.proto` 单独以 `-I proto/rag/v1` 生成，产出裸 `rag_pb2.py`
（**不含包路径**），供 `app/rag_engine/` 包内使用。

### 3.3 生成后修正（rag_pb2_grpc.py 相对导入）

`protoc` 不感知 Python 包结构，`rag_pb2_grpc.py` 默认生成绝对导入
`import rag_pb2 as rag__pb2`，但该文件是 `app.rag_engine` 包的一部分，绝对导入在包被 import
时失败。生成后须将这一行改为相对导入：

```
from . import rag_pb2 as rag__pb2
```

（沿用 `RAG-REFACTOR-STEP-2-CONTRACT.md` §1.4 已确立约定；此修正不影响 proto 契约本身。
`kb.v1` / `common.v1` 生成物用包内绝对导入，无需此修正。）

### 3.4 可复现性

以锁定版本按 §3.2/§3.3 重生成，与仓库现有 tracked 生成物**逐字节一致**（12 份全等：
`kb_service_pb2.py` / `kb_service_pb2.pyi` / `kb_service_pb2_grpc.py`、
`common_pb2.py` / `common_pb2.pyi` / `common_pb2_grpc.py`、
`rag_pb2.py` / `rag_pb2.pyi` / `rag_pb2_grpc.py`、
`inference_service_pb2.py` / `inference_service_pb2.pyi` / `inference_service_pb2_grpc.py`）。该一致性由
`tests/test_proto_contract.py::test_generated_artifacts_match_proto_source` 强制
（改了 proto 源必须重新生成并提交，否则运行时加载的是旧契约）。

## 4. D2：身份契约测试边界（ADR §D2）

身份机制（`TenantContext`、`x-user-id` gRPC metadata 等）**原样保留，零改动**（D2 暂缓）。
契约测试仅覆盖**租户上下文传递正确性**——即 tenant 过滤按请求携带的 `tenant_id` 生效、
metadata 缺失不导致越权——**不针对具体 header 形态/名称做强断言**（形态属演进期议题）。

## 5. D3：对 Core 无契约 + RFC 流程（ADR §D3）

拆分后 kb-service **不再调用 Core**，故**无调用即无契约**，对 Core 方向不设契约测试。
未来若产生新的 Core 依赖，须走 RFC 流程（ADR §D3 line 153-154 原文）：

> kb 提案（端点、动机、兼容性影响）→ Core 评审 → 发新版本 → pin 升级。
> 允许改：新增端点、废弃端点、语义修正；不允许：静默变更。

> 对 rag-engine proto 与对上 gRPC 契约不受此流程影响，照常 pin 版本。

## 6. 对 inference-service：内部 endpoint 解析（直连 svc）

知识库问答/解析需要按租户所选推理服务直连后端。**唯一路径**（`inference.v1`）：
kb-service 以 `inference_service_id`（推理服务版本 UUID）调用 inference-service 的内部 gRPC

- 地址：`INFERENCE_SERVICE_GRPC_ADDR`（部署注入，不写死）
- RPC：`inference.v1.InferenceServiceManager/ResolveInternalEndpoint`
- 传输：mTLS（`INFERENCE_SERVICE_TLS_NAME` + `INFERENCE_MTLS_CERT_DIR`；生产必须
  配置，缺证书即报错，绝不静默降级为明文或关闭校验）

请求只传 `inference_service_id`（UUID）；租户经 gRPC metadata `x-ani-tenant-id`
传递（不写进请求体，调用方无法靠伪造字段越权）。模型名/服务名一律不当版本 UUID。
响应返回运行时快照：

- `base_url`：OpenAI 客户端 base URL，**必须已含 `/v1` 后缀**（客户端校验，缺失即报
  `invalid base_url ... must include '/v1'`）
- `served_model_name`：实际模型名——**后续 OpenAI 请求体的 `model` 必须用它**
- `inference_service_id`：回显的版本 UUID（缺失时沿用请求值）
- `model_version_id`：具体模型版本 id，维度缓存的键（版本变化 → 维度失效重探）

`base_url` 是运行时地址快照，**不永久缓存**：kb-service 每次模型调用前重新解析。
错误映射（gRPC status code）：

| 错误 | 语义 | kb 侧处理 |
|---|---|---|
| `NOT_FOUND` | 当前租户没有该版本部署 | `InferenceServiceNotFoundError`；问答链路报 `FAILED_PRECONDITION`，不降级 |
| `UNAVAILABLE` | 部署未就绪 / 地址暂不可用（含发布窗口） | 客户端 sleep 0.5s 重试一次，仍失败则 `InferenceServiceNotReadyError`（问答链路报错） |
| `INVALID_ARGUMENT` | `inference_service_id` 非法 | `InferenceServiceClientError`（问答链路报错） |
| 其他 | 身份/权限/下游故障 | `InferenceServiceClientError`，保留真实原因 |

> **问答链路严格解析**：`Query`/`Query 流式`/`Retrieve` 走
> `_resolve_required_runtime_endpoint`，解析优先级为 **请求 UUID → 请求旧模型名
> （查映射表）→ KB 行新列 → KB 行旧列（查映射表）→ 环境变量兜底（仅单租户）→
> 报错**。全链皆无 → `INVALID_ARGUMENT`；UUID 无法解析为运行地址 →
> `FAILED_PRECONDITION`。不再静默回退 rag-engine 默认端点/默认模型。
> 解析消费者（parse）embedding 失败即 run 失败、chat 失败仅跳过摘要；
> 重建消费者同样失败即 run 失败。

解析结果（`base_url` + `served_model_name`）经 `rag.v1` 的 Embed/Generate 请求
（`runtime_endpoint` + `model` 字段）透传给 rag-engine 直连调用：Embed 落
`{base_url}/embeddings`，Generate/GenerateStream 落 `{base_url}/chat/completions`。

- **模型即租户边界**：同一租户内一个推理服务版本对应一个已发布服务；kb 侧按角色
  分别解析（embedding / chat），每次调用都重新解析（地址不缓存，维度按
  `model_version_id` 缓存）。
- **网络前置**：NetworkPolicy 须放行 kb-service → 推理控制面端口与
  kb-service → 返回的推理 SVC。
- **不外发**：`base_url` 属集群内部地址；本 RPC 仅供服务间调用。
- **契约来源与已知差异**：kb-service 侧副本
  `proto/inference/v1/inference_service.proto`（生成物落 `app/generated/inference/v1/`），
  真源在 Inference 仓。自上游 `api/v1.7.4` 起，请求字段为
  `inference_service_id = 2`（`model_version_id = 1` 已 reserved），与本地副本一致；
  本地副本仅多出 kb 侧的注释与服务声明，无 wire 差异。来源版本见 §7.1。
  stub 单测不作为联调证据。

## 7. 上游来源记录（provenance）

本仓的 `inference.v1` proto 为上游副本，每次从上游同步 `.proto` 时**必须**更新本节登记
（含 tag / SHA / 同步日期），保证文档可追溯当前副本对应的上游版本。

### 7.1 当前登记

```
接口：inference.v1.InferenceServiceManager/ResolveInternalEndpoint
上游仓库：ani-stack/ani-inference-service（https://cnb.cool/ani-stack/ani-inference-service）
上游标签：api/v1.7.4
上游提交：8c4ec54bb724d9ab5f8a02e42c806891be111251
上游文件：api/inference/v1/internal_endpoint.proto（消息定义）
          api/inference/v1/inference.proto:436-438（service InferenceServiceManager 声明）
KB 内文件：proto/inference/v1/inference_service.proto
同步日期：2026-12-03
契约备注：
  1) 请求字段 inference_service_id 必须用 field tag 2；上游 `api/v1.7.4` 已
     `reserved 1; reserved "model_version_id";`，即上游只认 tag 2、忽略 tag 1
     （传 tag 1 返回 "inference_service_id is required"，mTLS 实测确认）。
  2) 响应字段：base_url=1、served_model_name=2、inference_service_id=3、
     model_version_id=4（维度缓存键）。
  3) 本地副本与上游 api/v1.7.4 的差异仅在注释与 go_package（kb 侧为
     github.com/kubercloud/ani/pkg/generated/pb/inference/v1），wire 定义一致。
```

### 7.2 同步流程（每次更新 `.proto` 时执行）

1. 确认上游来源版本：取**标签**及其完整 SHA（`git ls-remote --tags <upstream>`，
   取 `api/vX.Y.Z^{}` 指向的提交）；
2. 拉取该标签的 `api/inference/v1/internal_endpoint.proto` 与
   `api/inference/v1/inference.proto`（service 声明），核对字段名/tag 与本地副本一致
   （尤其 `ResolveInternalEndpointRequest.inference_service_id = 2`）；
3. 拷贝确认后的定义更新 `proto/inference/v1/inference_service.proto`
   （保留 kb 侧注释与 go_package），回归 field tag 2 约束；
4. 按 §3.2 重新生成 `app/generated/inference/v1/`
   （`tests/test_proto_contract.py` 会强制生成物与 proto 源一致）；
5. 更新 §7.1 的上游标签 / 上游提交 / 同步日期。

