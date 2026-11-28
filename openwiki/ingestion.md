---
type: "concept"
title: "文档与异步任务"
description: "说明上传、解析、工作队列和重建的实际处理"
tags: ["ani-kb-service", "ingestion"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:15:54.914Z
sources:
  - id: openwiki-source-021fac1d21e4658481d87973
    resource: repo://app/api/grpc_server.py
  - id: openwiki-source-cd38010baae305508d720ee2
    resource: repo://app/consumers/rebuild_consumer.py
  - id: openwiki-source-0af42f5e496348ce38610179
    resource: repo://app/outbox/dispatcher.py
  - id: openwiki-source-fa93ff58fbe8fc085a4979af
    resource: repo://app/services/parse_orchestrator.py
generated: { by: "codex", at: "2026-11-28T07:15:54.914Z" }
---

# 文档与异步任务

## 直传与提交

1. `GetDocumentUploadURL` 校验租户范围内目标 KB 存在、当前未重建，分配文档 ID，并对 KB 自有 bucket 中的文档 key 签发 PUT URL。客户端直接向 RustFS 上传。 [预签入口](../app/api/grpc_server.py#L935-L983)
2. `CompleteDocumentUpload` 核对对象存在、实际大小和有效限制；对象缺失或为空是 `FailedPrecondition`，RustFS 读取出错是 `Unavailable`。首次提交以事务写文档、操作、审计和 outbox，返回用于轮询的异步引用；同一幂等请求可返回已记录的任务。 [对象校验](../app/api/grpc_server.py#L1191-L1264) · [受理事务](../app/api/grpc_server.py#L1270-L1426) · [原子记录的回归](../tests/test_complete_upload.py#L299-L334)
3. Outbox dispatcher 定期扫描未发送事件，发布成功后再批量标记。JetStream 发布等待 PubAck，特殊的无 JetStream 分支调用 NATS core。解析 consumer 确认已处理消息，未捕获异常时保留交付供后续 redelivery。 [投递](../app/outbox/dispatcher.py#L215-L300) · [消费确认](../app/consumers/parse_consumer.py#L275-L343)

## 解析、重解析与重建

解析 orchestrator 从 RustFS 取文档读 URL，调用 rag-engine Parse 获得父块、子块和图片，把图片写回对象存储。对子块与可生成的摘要向量化并写 Milvus，将父块、子块和摘要写 PostgreSQL。文档状态沿 `pending → parsing → indexing → ready/failed`；已就绪文档可跳过重复消费，消费者随后依据文档终态关闭操作。 [解析状态与输入](../app/services/parse_orchestrator.py#L197-L304) · [图片](../app/services/parse_orchestrator.py#L305-L379) · [向量和块](../app/services/parse_orchestrator.py#L431-L535) · [关闭操作](../app/consumers/parse_consumer.py#L488-L555)

`ReparseDocument` 以任务和 outbox 重新提交单文档解析。`RebuildKB` 以条件更新接管知识库并发出独立任务。重建 consumer 先解析 embedding 端点，再用探测到的维度或配置缺省重建 Milvus collection、逐文档写入，退出时尝试恢复 KB 为 `active`。摘要生成 endpoint 故障走跳过摘要分支；解析/重建操作状态用 `GetOperation` 查询。 [重解析/重建契约](../proto/kb/v1/kb_service.proto#L94-L119) · [重建事务](../app/api/grpc_server.py#L2997-L3132) · [重建端点及 collection](../app/consumers/rebuild_consumer.py#L443-L520) · [恢复状态和任务结果](../app/consumers/rebuild_consumer.py#L606-L655)

存储边界见[知识库与数据边界](data.md)，子组件契约见 [RAG Engine](rag-engine.md)。
