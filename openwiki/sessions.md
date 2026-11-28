---
type: "concept"
title: "KB 会话、消息与引用"
description: "介绍会话持久化、缓存窗口、消息分页和来源投影"
tags: ["ani-kb-service", "sessions"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:42:58.276Z
sources:
  - id: openwiki-source-021fac1d21e4658481d87973
    resource: repo://app/api/grpc_server.py
  - id: openwiki-source-17cda524ba952eb33100006e
    resource: repo://app/session/cache.py
generated: { by: "codex", at: "2026-11-28T07:42:58.276Z" }
---

# KB 会话、消息与引用

同步问答先按租户查 KB 配置。没有 session ID 时生成 UUID，会话和用户消息在同一事务写入。完成回答时记录助手消息、来源及模型用量，随后写近期缓存。同步问答进入 orchestrator 后失败时尝试持久化助手错误占位及 `kb.query` 审计，再回传原错误。 [同步会话](../app/api/grpc_server.py#L1679-L1744) · [正常及失败结果](../app/api/grpc_server.py#L1758-L1803) · [助手消息写入](../app/api/grpc_server.py#L2178-L2204) · [失败写入](../app/api/grpc_server.py#L2249-L2283)

## 历史窗口和分页

Valkey 缓存缺省保留 24 小时、最新 20 条，读取按窗口中的时间顺序。若缓存无记录或读取异常，查询从 PostgreSQL 列会话消息。管理读接口 `GetSessionMessages` 首先核验 KB 与会话关系，再按 `created_at,id` 组合游标分页。删除在数据库删除会话后对缓存执行尽力失效。 [缓存窗口](../app/session/cache.py#L30-L79) · [缓存读取](../app/session/cache.py#L117-L145) · [历史降级](../app/api/grpc_server.py#L2401-L2426) · [会话消息与删除](../app/api/grpc_server.py#L2587-L2735)

`ListKBCitations` 从助手消息的来源 JSON 投影引用。每条消息内按 doc ID 保留最高分来源，引用 ID 由 KB、message 和 doc 的组合派生。异常 JSON 或不可解析来源项跳过，分页基于原消息位置。 [引用读 RPC](../app/api/grpc_server.py#L3258-L3358) · [消息读取](../app/repositories/message.py#L415-L474)

问答本身见[KB 问答、模型端点与检索](query.md)。
