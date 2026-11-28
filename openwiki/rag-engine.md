---
type: "concept"
title: "RAG Engine 解析与模型服务"
description: "说明独立 stateless RPC 的输入、输出、模型与错误"
tags: ["ani-kb-service", "rag-engine"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:42:58.276Z
sources:
  - id: openwiki-source-1fe7dff051c91f65ff67e60b
    resource: repo://rag-engine/app/grpc/server.py
  - id: openwiki-source-a435b18214d496689ff3b946
    resource: repo://rag-engine/app/services/chunk_service.py
  - id: openwiki-source-b99b781f250f0744c006a778
    resource: repo://rag-engine/app/services/generate_rpc_service.py
  - id: openwiki-source-3814ffe20c0ac0431cc789c9
    resource: repo://rag-engine/app/services/parse_service.py
generated: { by: "codex", at: "2026-11-28T07:42:58.276Z" }
---

# RAG Engine 解析与模型服务

独立 rag-engine 进程启动 FastAPI 及后台 `grpc.aio`，提供 Parse、Embed、Generate 和 GenerateStream。它在 RPC 内解析或调用相应模型，KB 负责知识库状态、对象与索引写入。 [RAG 启动](../rag-engine/main.py#L29-L76) · [gRPC server](../rag-engine/app/grpc/server.py#L645-L702) · [RPC 契约](../proto/rag/v1/rag.proto#L21-L36) · [KB 落库](../app/services/parse_orchestrator.py#L431-L508)

## 解析和切块

Parse 将下载地址内容写到临时文件，调用 ParseService 和 ChunkService，返回父块、子块及内嵌图片并清理文件。PDF 文本用 PyMuPDF，Markdown/TXT 直接读，Office 用 DoclingReader；表格可形成一个父块与按数据行拆出的子块。 [Parse RPC](../rag-engine/app/grpc/server.py#L164-L264) · [格式分派](../rag-engine/app/services/parse_service.py#L383-L438) · [切块](../rag-engine/app/services/chunk_service.py#L473-L539)

## 向量与生成

Embed 空批量直接返回空结果；非空批量要求 runtime endpoint，经 OpenAI-compatible client 返回展平向量、维度和数量。同步与流式生成同样需要显式端点，并按端点复用 OpenAI 客户端。同步生成根据上下文窗口和历史重新预算分段，后续段可 refine，并累计用量。 [Embed](../rag-engine/app/grpc/server.py#L268-L324) · [端点规范化](../rag-engine/app/core/endpoints.py#L13-L36) · [客户端缓存](../rag-engine/app/services/generate_rpc_service.py#L424-L459) · [预算](../rag-engine/app/services/generate_rpc_service.py#L469-L499) · [同步生成](../rag-engine/app/services/generate_rpc_service.py#L662-L736)

Generate 将缺少端点、超时、后端不可用映射为 gRPC 参数、deadline 与 unavailable 错误；流式路径使用 worker thread 迭代模型流，由 gRPC 发送片段和结束用量。 [生成错误](../rag-engine/app/grpc/server.py#L328-L384) · [流式生成](../rag-engine/app/grpc/server.py#L388-L490)

KB 何时调用各接口见[文档直传、解析与索引](ingestion.md)和[KB 问答、模型端点与检索](query.md)。
