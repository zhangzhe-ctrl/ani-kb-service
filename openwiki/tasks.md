---
type: "concept"
title: "KB 后台任务与投递"
description: "解释任务记录、outbox、JetStream 和消费结果的持久边界"
tags: ["ani-kb-service", "tasks"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:42:58.276Z
sources:
  - id: openwiki-source-99f149ba816884de04775298
    resource: repo://app/consumers/parse_consumer.py
  - id: openwiki-source-0af42f5e496348ce38610179
    resource: repo://app/outbox/dispatcher.py
  - id: openwiki-source-b416d78bdbd9553046359ac9
    resource: repo://app/repositories/operation.py
  - id: openwiki-source-af8b33c55c1297a2a23560ab
    resource: repo://migrations/010_kb_operations.sql
generated: { by: "codex", at: "2026-11-28T07:42:58.276Z" }
---

# KB 后台任务与投递

上传、重解析、重建在 PostgreSQL 保存 `kb_operations` 及 `kb_outbox_events`。操作表按租户与幂等键提供唯一约束，业务事务可通过 `create_operation_in_tx` 同时记录资源写入和待发事件。解析与重建返回持久 task 引用；`GetOperation` 读取指定租户的操作，`ListOperations` 按过滤条件和 `created_at,id` 游标分页，包含状态、payload、result 和时间字段。 [任务表](../migrations/010_kb_operations.sql#L10-L35) · [同事务写入](../app/repositories/operation.py#L91-L133) · [操作分页](../app/repositories/operation.py#L259-L346) · [操作 RPC](../app/api/grpc_server.py#L4070-L4161)

## 投递与确认

Dispatcher 扫描未发送 outbox 事件，分配默认解析主题或重建主题。JetStream 路径等待 PubAck，再批量标记已投递；后续消息失败时，已经成功的本批 ID 仍批量标记，剩余记录保持待发送。无 JetStream 接口时有 NATS core 发布分支。 [主题和接线](../main.py#L383-L404) · [扫描和发布](../app/outbox/dispatcher.py#L215-L300)

Consumer 使用 ANI_TASKS 的 durable push/显式 ACK。解析消费者以 heartbeat 续交付，无法解码的数据与正常结束的消息收到 ACK，非预期异常保留消息等待 redelivery。解析任务最终以文档 `ready/failed` 决定 `completed/failed`，同时更新对应解析审计。 [Stream 与 consumer](../app/consumers/jetstream.py#L44-L113) · [解析 heartbeat/ACK](../app/consumers/parse_consumer.py#L275-L343) · [终态映射](../app/consumers/parse_consumer.py#L510-L555) · [任务和审计收尾](../app/consumers/parse_consumer.py#L626-L710)

重建领取把 `pending/running` 操作改成 `running`，已终止的任务不会重复执行。重建入口是否运行由配置决定。 [领取条件](../app/repositories/operation.py#L192-L222) · [重建接线](../main.py#L331-L381)

参见[文档直传、解析与索引](ingestion.md)和[知识库重建](rebuild.md)。
