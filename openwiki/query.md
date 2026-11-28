---
type: "concept"
title: "KB 问答、模型端点与检索"
description: "解释 Query/Retrieve 从 KB 配置到检索和生成的真实路径"
tags: ["ani-kb-service", "query"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:42:58.276Z
sources:
  - id: openwiki-source-021fac1d21e4658481d87973
    resource: repo://app/api/grpc_server.py
  - id: openwiki-source-df288d27c0bde4ff6e76b274
    resource: repo://app/services/query_orchestrator.py
  - id: openwiki-source-b4b0614d865a93d2d1d2db2a
    resource: repo://app/services/retrieve_service.py
generated: { by: "codex", at: "2026-11-28T07:42:58.276Z" }
---

# KB 问答、模型端点与检索

`Query` 返回同步答案、引用、会话与用量。`Retrieve` 对同一问答链路提供流式事件，发送 token、sources、done；内部无结果事件在 RPC 层转换为承载固定提示的 token。请求和 KB 的配置决定 top_k、阈值、mode 与 chat 模型。 [同步参数](../app/api/grpc_server.py#L1711-L1780) · [流式映射](../app/api/grpc_server.py#L2118-L2154)

## Inference resolver

正常接线下，KB 以 tenant ID 和模型名调用 `InferenceEndpointResolver.ResolveInternalEndpoint`，分别为向量化和 chat 解析 URL 与 canonical model。请求没有 chat 模型名时用知识库默认值；缺少必需模型返回 `InvalidArgument`，解析失败返回 `FailedPrecondition`。客户端将下游未找到、未就绪、endpoint 错误映射为不同异常，并对识别到的未就绪状态做有限重试。 [resolver 契约](../proto/inference/resolver/v1/inference_endpoint_resolver.proto#L10-L27) · [错误映射](../app/api/grpc_server.py#L239-L289) · [gRPC 客户端](../app/inference_service/client.py#L122-L205) · [问答接线](../app/api/grpc_server.py#L2479-L2510)

## 检索与回答

| mode | 处理路径 |
| --- | --- |
| vector | 通过 RAG Embed 得到向量，到已登记的 Milvus collection 做搜索。 |
| keyword | PostgreSQL 以租户和 KB ID 过滤关键词匹配块。 |
| hybrid | 用 Reciprocal Rank Fusion 合并向量与关键词排名。 |

结果统一回填缺少的父块、替换父块并去重。hybrid 和 vector 以最大向量相似度做阈值输入；keyword 使用关键词结果的最大分值。空结果或低分时 orchestrator 跳过生成，返回零模型用量；正常流式链路调用 GenerateStream 并记录 token 值与后端用量。 [检索实现](../app/services/retrieve_service.py#L157-L240) · [RRF](../app/services/rrf.py#L22-L60) · [同步门槛](../app/services/query_orchestrator.py#L150-L200) · [流式门槛及事件](../app/services/query_orchestrator.py#L265-L344)

消息持久化及引用机制见[会话、消息和引用](sessions.md)。
