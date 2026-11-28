---
type: "concept"
title: "知识库生命周期与数据"
description: "解释建库、删除、配置与存储职责"
tags: ["ani-kb-service", "data"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:42:58.276Z
sources:
  - id: openwiki-source-021fac1d21e4658481d87973
    resource: repo://app/api/grpc_server.py
  - id: openwiki-source-fa93ff58fbe8fc085a4979af
    resource: repo://app/services/parse_orchestrator.py
generated: { by: "codex", at: "2026-11-28T07:42:58.276Z" }
---

# 知识库生命周期与数据

## 知识库的创建与删除

`CreateKB` 解析 embedding 模型，插入 PostgreSQL 记录，再经已选 Inference 端点和 RAG Embed 探测集合维度；探测失败时用配置维度。创建 COSINE Milvus collection 后保存 collection 名。collection 创建失败，当前入口会软删除已建 KB 并返回 `Unavailable`。建库幂等记录仅在原知识库仍存活时回放，以允许删除后同名新建。 [建库与嵌入缺省](../app/api/grpc_server.py#L350-L413) · [集合建立与结果](../app/api/grpc_server.py#L466-L536)

`DeleteKB` 先按租户边界处理数据库记录，随后尽力清理创建重放记录、Milvus collection 和 RustFS 的 KB 前缀。数据库删除与外部回收属于不同阶段，外部删除故障保留日志。 [数据库级联](../app/repositories/knowledge_base.py#L279-L352) · [删除入口与回收](../app/api/grpc_server.py#L774-L877)

## 数据所有者

| 对象 | 存储职责 |
| --- | --- |
| 知识库和文档基本信息 | PostgreSQL 的 `knowledge_bases`、`kb_documents`。 [表定义](../migrations/011_kb_b_layer_tables_baseline.sql#L46-L98) |
| 持久内容 | KB 的 RustFS bucket 保存原文与图片；KB 保存对象 key，消费方用预签链接读写。 [客户端](../app/object_store/rustfs_client.py#L182-L245) |
| 检索索引 | Milvus 按已登记 collection 保存向量及元数据，`kb_chunks` 保存结构化块。 [向量与块写入](../app/services/parse_orchestrator.py#L431-L508) |
| 会话与操作 | PostgreSQL 保存 session、消息、操作、outbox，Valkey 缓存近期会话消息。 [消息表](../migrations/011_kb_b_layer_tables_baseline.sql#L103-L134) · [操作表](../migrations/010_kb_operations.sql#L10-L35) · [缓存](../app/session/cache.py#L47-L80) |

`UpdateKBConfig` 修改 embedding 模型或 chunk size 时，在同一事务提交整库重建。其他配置与实际触发边界见[知识库重建](rebuild.md)。 [配置更新](../app/api/grpc_server.py#L3647-L3721)
