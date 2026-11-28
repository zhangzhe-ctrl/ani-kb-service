---
type: "concept"
title: "知识库与数据边界"
description: "说明表、存储、配置重建及租户数据边界"
tags: ["ani-kb-service", "data"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:15:54.914Z
sources:
  - id: openwiki-source-021fac1d21e4658481d87973
    resource: repo://app/api/grpc_server.py
  - id: openwiki-source-2376cede201341dbf0c43e26
    resource: repo://app/repositories/knowledge_base.py
  - id: openwiki-source-44f5a30c9ad0b913d453fbea
    resource: repo://app/repositories/permission.py
  - id: openwiki-source-1b3837c933459243254c0fc5
    resource: repo://app/repositories/rls.py
  - id: openwiki-source-4b4ef053e34376d3efdd6bb0
    resource: repo://migrations/011_kb_b_layer_tables_baseline.sql
  - id: openwiki-source-83f47b226ee8a207fb0bb63a
    resource: repo://migrations/012_kb_explicit_tenant_isolation.sql
generated: { by: "codex", at: "2026-11-28T07:15:54.914Z" }
---

# 知识库与数据边界

## 读写数据的位置

| 数据 | 实现 |
| --- | --- |
| 知识库与文档、会话和消息 | PostgreSQL 的 `knowledge_bases`、`kb_documents`、`kb_sessions`、`kb_messages`。 [表定义](../migrations/011_kb_b_layer_tables_baseline.sql#L46-L134) |
| 文档正文与解析后图片 | 以对象 key 保存于 KB 的 RustFS bucket，文档上传的正本 key 由 KB ID 和文档 ID 组成。 [上传地址](../app/api/grpc_server.py#L949-L981) · [解析图片](../app/services/parse_orchestrator.py#L294-L330) |
| 向量与检索块 | Milvus collection 保存向量和元数据，PostgreSQL `kb_chunks` 保存可查的父块、子块和摘要。 [切块写入](../app/services/parse_orchestrator.py#L431-L508) |
| 操作与投递 | `kb_operations` 保存操作及幂等请求，`kb_outbox_events` 保存待发布事件。 [操作表](../migrations/010_kb_operations.sql#L10-L35) · [outbox 表](../migrations/009_kb_outbox.sql#L10-L23) |

## 租户范围、配置与权限记录

获知租户作用域后，仓储 SQL 以显式、参数化 `tenant_id` 与资源 ID 查询。迁移 012 停用 KB 相关表的 RLS、用 tenant 与 ID 组合约束连接文档、会话等关系。名称仍叫 `set_tenant_context` 的函数只校验 UUID。合法租户读取不到指定资源时，例如 `GetKB`，返回 `NotFound`。 [迁移与关系](../migrations/012_kb_explicit_tenant_isolation.sql#L61-L140) · [UUID 校验](../app/repositories/rls.py#L24-L43) · [租户查询](../app/repositories/knowledge_base.py#L104-L132) · [GetKB](../app/api/grpc_server.py#L551-L568)

`GetKBPermissions` 与 `UpdateKBPermissions` 读取或更新 `public_read` 和 `allowed_user_ids`。没有权限记录时返回私有、空名单；更新采用 tenant-scoped UPSERT。审计日志和操作列表有独立 RPC。 [权限仓储](../app/repositories/permission.py#L19-L84) · [权限和审计契约](../proto/kb/v1/kb_service.proto#L68-L119)

`UpdateKBConfig` 在事务内更新配置，并在实际改变 embedding 模型或 chunk size 时提交重建；重建触发失败会令同一事务回滚。并发重建由 KB 从 `active` 到 `rebuilding` 的条件更新控制。 [配置改变](../app/api/grpc_server.py#L3630-L3667) · [同事务重建](../app/api/grpc_server.py#L3690-L3721) · [重建状态](../app/api/grpc_server.py#L2997-L3042)

相关流程见[文档与异步任务](ingestion.md)和[问答与检索](query.md)。
