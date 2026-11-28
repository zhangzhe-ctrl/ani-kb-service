---
type: "guide"
title: "KB 从哪里开始"
description: "定位知识库服务、独立 RAG 进程和操作查询入口"
tags: ["ani-kb-service", "quickstart"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:15:54.914Z
sources:
  - id: openwiki-source-79419e92d1a6db9c172371bf
    resource: repo://deploy/kubernetes/kb.yaml.template
  - id: openwiki-source-a0a8ed0af3dd5956e7916853
    resource: repo://proto/kb/v1/kb_service.proto
  - id: openwiki-source-d2950471b9a633068da6a923
    resource: repo://proto/rag/v1/rag.proto
generated: { by: "codex", at: "2026-11-28T07:15:54.914Z" }
---

# KB 从哪里开始

`ani-kb-service` 管理知识库、文档、配置、权限记录、任务和问答会话。同一仓库包含独立部署的 `rag-engine`，KB 通过 gRPC 调用其解析、向量化和答案生成。 [KB 契约](../proto/kb/v1/kb_service.proto#L13-L119) · [RAG 契约](../proto/rag/v1/rag.proto#L21-L36) · [两个部署](../deploy/kubernetes/kb.yaml.template#L101-L154) · [RAG 部署](../deploy/kubernetes/kb.yaml.template#L183-L233)

| 任务 | Wiki |
| --- | --- |
| 定位启动、依赖和健康接口 | [进程与部署](runtime.md) |
| 查看知识库数据、配置和租户作用域 | [知识库与数据边界](data.md) |
| 接入上传、重解析、重建，查询操作状态 | [文档与异步任务](ingestion.md) |
| 查询、检索与会话 | [问答与检索](query.md) |
| 理解下游解析器和模型调用边界 | [RAG Engine](rag-engine.md) |

上传或重建返回 `AsyncTaskRef`，用 `GetOperation` 或 `ListOperations` 查结果；`GetDocument` 提供文档自身的解析状态。 [操作契约](../proto/kb/v1/kb_service.proto#L27-L42) · [查询任务](../proto/kb/v1/kb_service.proto#L97-L119)
