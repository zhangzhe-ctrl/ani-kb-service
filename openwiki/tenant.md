---
type: "concept"
title: "租户范围、权限与审计"
description: "说明租户隔离的 SQL、关系约束和权限记录职责"
tags: ["ani-kb-service", "tenant"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:42:58.276Z
sources:
  - id: openwiki-source-021fac1d21e4658481d87973
    resource: repo://app/api/grpc_server.py
  - id: openwiki-source-2376cede201341dbf0c43e26
    resource: repo://app/repositories/knowledge_base.py
  - id: openwiki-source-44f5a30c9ad0b913d453fbea
    resource: repo://app/repositories/permission.py
  - id: openwiki-source-1b3837c933459243254c0fc5
    resource: repo://app/repositories/rls.py
  - id: openwiki-source-83f47b226ee8a207fb0bb63a
    resource: repo://migrations/012_kb_explicit_tenant_isolation.sql
generated: { by: "codex", at: "2026-11-28T07:42:58.276Z" }
---

# 租户范围、权限与审计

## 租户关系

KB RPC 接收 tenant ID，仓储读写以参数化 `tenant_id` 与相应资源引用形成作用域。迁移 012 关闭业务表 RLS，并把文档、块、会话、消息等关系替换或补成复合 tenant/resource 外键。保留的 `set_tenant_context` 只校验 UUID。对于租户作用域内无法读取到的 KB 或操作，业务接口返回 `NotFound`。 [迁移](../migrations/012_kb_explicit_tenant_isolation.sql#L61-L145) · [UUID 函数](../app/repositories/rls.py#L24-L43) · [KB 查询](../app/repositories/knowledge_base.py#L104-L132) · [操作查询](../app/api/grpc_server.py#L4135-L4161)

PostgreSQL 的 tenant 条件同时用于会话与消息的层级映射。读取消息前，先查 KB 存在，再确认 session 属于该 KB 和租户。跨租户查询的代码回归可从现有测试定位。 [会话所有权](../app/api/grpc_server.py#L2610-L2635) · [跨租户测试](../tests/test_explicit_tenant_isolation.py#L127-L172)

## 权限配置与审计记录

`GetKBPermissions` 确认 KB 可读后，若无权限行返回 `public_read=false`、空 allowed users，`updated_at` 回落到 KB 的创建时间。`UpdateKBPermissions` 的持久写入在条件 UPSERT 冲突分支仍要求匹配租户。查看权限配置、会话和审计时使用相应 RPC。 [权限读取](../app/api/grpc_server.py#L3427-L3460) · [权限写入](../app/repositories/permission.py#L53-L84) · [RPC](../proto/kb/v1/kb_service.proto#L68-L112)

操作写入与审计读取均沿数据库租户范围，查询 `ListKBAuditLogs` 使用分页。异步文档解析的审计记录也由 consumer 随任务结果更新。 [审计入口](../app/api/grpc_server.py#L4000-L4067) · [任务和审计收尾](../app/consumers/parse_consumer.py#L626-L710)
