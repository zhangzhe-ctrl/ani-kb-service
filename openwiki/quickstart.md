---
type: "guide"
title: "KB 源码导航"
description: "按业务任务找到 KB 与 RAG 的实现"
tags: ["ani-kb-service", "quickstart"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:42:58.276Z
sources:
  - id: openwiki-source-a0a8ed0af3dd5956e7916853
    resource: repo://proto/kb/v1/kb_service.proto
  - id: openwiki-source-d2950471b9a633068da6a923
    resource: repo://proto/rag/v1/rag.proto
generated: { by: "codex", at: "2026-11-28T07:42:58.276Z" }
---

# KB 源码导航

`ani-kb-service` 负责知识库、文档、任务、问答、权限记录和会话。仓库中的 `rag-engine/` 作为独立进程部署，通过 gRPC 提供解析、嵌入、生成和流式生成。 [KB 服务](../proto/kb/v1/kb_service.proto#L13-L119) · [RAG 服务](../proto/rag/v1/rag.proto#L21-L36) · [RAG 启动](../rag-engine/main.py#L29-L76)

| 想了解 | 从这里开始 |
| --- | --- |
| 进程、启动参数、部署 | [进程与就绪](runtime.md)、[配置参考](configuration.md)、[部署与校验](deployment.md) |
| 知识库、存储、租户、权限 | [知识库生命周期与数据](data.md)、[租户范围、权限和审计](tenant.md) |
| 文档直传、解析、重解析、整库重建 | [文档与文件索引](ingestion.md)、[后台任务与投递](tasks.md)、[知识库重建](rebuild.md) |
| 问答、来源、对话与下游模型调用 | [问答与检索](query.md)、[会话、消息和引用](sessions.md)、[RAG Engine](rag-engine.md) |

上传完成、重解析和重建返回异步 task 引用。调查进度时使用 `GetOperation` 或 `ListOperations`，随后查看文档的 `parse_status` 或知识库的状态。 [文档上传](../proto/kb/v1/kb_service.proto#L27-L42) · [任务查询](../proto/kb/v1/kb_service.proto#L97-L119)
