---
type: "concept"
title: "问答与检索"
description: "说明同步问答、流式输出、模型端点和检索"
tags: ["ani-kb-service", "query"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:15:54.914Z
sources:
  - id: openwiki-source-021fac1d21e4658481d87973
    resource: repo://app/api/grpc_server.py
  - id: openwiki-source-df288d27c0bde4ff6e76b274
    resource: repo://app/services/query_orchestrator.py
  - id: openwiki-source-b4b0614d865a93d2d1d2db2a
    resource: repo://app/services/retrieve_service.py
generated: { by: "codex", at: "2026-11-28T07:15:54.914Z" }
---

# 问答与检索

`Query` 同步返回答案、来源、会话和 token 统计。`Retrieve` 在此仓库是流式问答入口，RPC 发送 token、sources、done，无结果也通过 token 承载固定提示。两个入口从 KB 配置取默认值，保存用户和助手消息。历史优先读 Valkey，缓存没有可用消息时读 PostgreSQL；会话、消息和引用有独立读接口。 [同步 RPC](../app/api/grpc_server.py#L1646-L1838) · [流式 RPC](../app/api/grpc_server.py#L1931-L2176) · [历史读取](../app/api/grpc_server.py#L2378-L2426) · [查询契约](../proto/kb/v1/kb_service.proto#L57-L92)

## 模型端点和检索

正常接线下，KB 使用 tenant 与模型名调用内部 `InferenceEndpointResolver.ResolveInternalEndpoint`。问答分别解析 embedding 和 chat 模型，使用下游返回的 runtime URL 与 canonical served-model 名称。有 resolver 的路径在缺少模型时返回 `InvalidArgument`，解析失败为 `FailedPrecondition`。 [resolver 契约](../proto/inference/resolver/v1/inference_endpoint_resolver.proto#L10-L27) · [模型解析错误](../app/api/grpc_server.py#L239-L289) · [同步问答接线](../app/api/grpc_server.py#L2479-L2510)

| 检索模式 | 数据读取与排序 |
| --- | --- |
| `vector` | rag-engine Embed 得到查询向量，在已登记的 Milvus collection 做向量搜索。 |
| `keyword` | PostgreSQL 按租户和 KB 查询关键词相关块。 |
| `hybrid` | 合并向量和关键词排名，应用 Reciprocal Rank Fusion。 |

检索结果会回填父块并替换去重。混合、纯向量模式以向量相似度的最大值供后续阈值判断，关键词模式使用关键词结果的最大分。 [检索分支](../app/services/retrieve_service.py#L157-L240) · [RRF](../app/services/rrf.py#L22-L60)

同步和流式 orchestrator 都在检索为空或分数低于阈值时返回无结果、用量为零，跳过后端生成。正常流式问答先返回 token，再给 sources 和带用量的 done。 [同步判定](../app/services/query_orchestrator.py#L150-L200) · [流式事件](../app/services/query_orchestrator.py#L265-L344)

模型执行端见 [RAG Engine](rag-engine.md)，索引写入见[文档与异步任务](ingestion.md)。
