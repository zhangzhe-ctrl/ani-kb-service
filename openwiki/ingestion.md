---
type: "concept"
title: "文档直传、解析与索引"
description: "从 RustFS 直传到向量、块、重解析和删除的正常链路"
tags: ["ani-kb-service", "ingestion"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:42:58.276Z
sources:
  - id: openwiki-source-021fac1d21e4658481d87973
    resource: repo://app/api/grpc_server.py
  - id: openwiki-source-5e47cd8a532cc2b8d5b610c3
    resource: repo://app/repositories/document.py
  - id: openwiki-source-fa93ff58fbe8fc085a4979af
    resource: repo://app/services/parse_orchestrator.py
generated: { by: "codex", at: "2026-11-28T07:42:58.276Z" }
---

# 文档直传、解析与索引

## 直传并提交

`GetDocumentUploadURL` 校验租户作用域内的 KB 存在且未重建，分配文档 ID，对 KB 自有 RustFS bucket 的 `{kb_id}/{doc_id}` 正本 key 签发预签 PUT。客户端直传后调用 `CompleteDocumentUpload`。入口调用 RustFS stat，按实际对象大小登记；对象缺失、为空或超过契约限额返回 `FailedPrecondition`，对象读故障返回 `Unavailable`。首次成功把文档、操作、审计和 outbox 放入同一事务；重放使用已记录的任务引用。 [预签](../app/api/grpc_server.py#L935-L983) · [对象检查](../app/api/grpc_server.py#L1191-L1264) · [原子受理](../app/api/grpc_server.py#L1270-L1426) · [受理回归](../tests/test_complete_upload.py#L299-L334)

## 从解析状态到检索块

执行端读取文档当前状态，跳过已经 ready 的重复消息。向 rag-engine 提供内网预签 URL，接收父块、子块与图片；图片写 RustFS，向量化采用嵌入端点，摘要只在生成路径可用时加入。子块和摘要向量写 Milvus，父块、子块及摘要落 PostgreSQL。文档状态依次经过 `pending`、`parsing`、`indexing`，最终为 `ready` 或 `failed`。 [状态与下载](../app/services/parse_orchestrator.py#L197-L304) · [图片处理](../app/services/parse_orchestrator.py#L305-L379) · [写索引及结果](../app/services/parse_orchestrator.py#L385-L535) · [消费端点与关闭](../app/consumers/parse_consumer.py#L447-L555)

`ReparseDocument` 把文档重置为 pending，清空旧解析错误、解析时间和块计数，在受理事务重新写解析任务与 outbox。解析过程清除该文档先前的块与旧向量后写入新内容。 [重解析 SQL](../app/repositories/document.py#L314-L342) · [重解析受理](../app/api/grpc_server.py#L2852-L2966) · [重写索引](../app/services/parse_orchestrator.py#L385-L408)

客户端取用文档产物使用 `GetObjectURL`。它校验 `{bucket}/{key}`、bucket 和 KB 前缀，再确认租户作用域内的 KB 存在后签发 public-view 预签 GET。解析消费的预签 GET 使用 internal-view。 [客户端取用](../app/api/grpc_server.py#L1029-L1098) · [两类视角](../app/object_store/rustfs_client.py#L207-L245)

任务如何送达及查询见[后台任务与投递](tasks.md)。
