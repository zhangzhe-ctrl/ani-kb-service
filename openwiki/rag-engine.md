---
type: "concept"
title: "RAG Engine"
description: "说明独立的解析、切块、嵌入与生成进程"
tags: ["ani-kb-service", "rag-engine"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:15:54.914Z
sources:
  - id: openwiki-source-1fe7dff051c91f65ff67e60b
    resource: repo://rag-engine/app/grpc/server.py
  - id: openwiki-source-a435b18214d496689ff3b946
    resource: repo://rag-engine/app/services/chunk_service.py
  - id: openwiki-source-3814ffe20c0ac0431cc789c9
    resource: repo://rag-engine/app/services/parse_service.py
generated: { by: "codex", at: "2026-11-28T07:15:54.914Z" }
---

# RAG Engine

仓库中的 `rag-engine/` 是独立 Python 进程，有自己的 Dockerfile、Service 和 Deployment。KB 经 gRPC 使用它；进程提供 Parse、Embed、Generate 与 GenerateStream。知识库状态、对象存储与索引写入由 KB 服务编排。 [镜像](../rag-engine/Dockerfile#L2-L18) · [进程](../rag-engine/main.py#L29-L76) · [服务契约](../proto/rag/v1/rag.proto#L21-L36) · [KB 解析接线](../main.py#L288-L321)

## 解析和切块

Parse 下载输入 URL 到临时文件，运行 ParseService、ChunkService，将父块、子块和内嵌图片字节返回给调用者，并清理临时文件。PDF 走 PyMuPDF 的文本路径，Markdown/TXT 直接读，Office 文档由 DoclingReader 提取；表格分块可生成表格父块和数据行子块。 [RPC 下载和处理](../rag-engine/app/grpc/server.py#L164-L264) · [解析分派](../rag-engine/app/services/parse_service.py#L383-L438) · [分块实现](../rag-engine/app/services/chunk_service.py#L473-L539)

## 嵌入与生成

Embed 对非空批量要求 `runtime_endpoint`，通过 OpenAI-compatible adapter 返回展平的向量、维度和数量。Generate 和 GenerateStream 同样要求请求提供端点；后端 URL 可由 host:port 规范化为 HTTP。生成 RPC 将后端超时、不可用和参数错误映射成 gRPC 结果，流式返回 token 和带 usage 的结束事件。 [Embed RPC](../rag-engine/app/grpc/server.py#L268-L324) · [批量向量 adapter](../rag-engine/app/core/embeddings.py#L79-L120) · [端点解析](../rag-engine/app/core/endpoints.py#L13-L36) · [生成结果与失败](../rag-engine/app/grpc/server.py#L328-L410) · [流式执行](../rag-engine/app/grpc/server.py#L412-L490)

KB 如何选择模型与会话见[问答与检索](query.md)，解析结果如何落库见[文档与异步任务](ingestion.md)。
