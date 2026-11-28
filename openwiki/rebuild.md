---
type: "concept"
title: "知识库重建与配置变更"
description: "说明重建受理锁、触发配置、集合创建和最终状态"
tags: ["ani-kb-service", "rebuild"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:42:58.276Z
sources:
  - id: openwiki-source-021fac1d21e4658481d87973
    resource: repo://app/api/grpc_server.py
  - id: openwiki-source-cd38010baae305508d720ee2
    resource: repo://app/consumers/rebuild_consumer.py
  - id: openwiki-source-fa93ff58fbe8fc085a4979af
    resource: repo://app/services/parse_orchestrator.py
generated: { by: "codex", at: "2026-11-28T07:42:58.276Z" }
---

# 知识库重建与配置变更

## 受理

`RebuildKB` 用 `active → rebuilding` 的条件更新作为同一 KB 的互斥，要求服务端读到可重建 KB。受理事务同时保存 `kb.rebuild` 审计、操作、outbox 并返回 async task 引用。单独重解析与上传走各自入口；例如准备上传地址时若 KB 正在重建，返回 `FailedPrecondition`。 [重建事务](../app/api/grpc_server.py#L2997-L3132) · [入口条件](../app/api/grpc_server.py#L3138-L3225) · [上传互斥](../app/api/grpc_server.py#L949-L963)

`UpdateKBConfig` 对实际改变的字段构建 patch。embedding 模型与 chunk size 的改动会在同一事务调用重建提交，使用由配置幂等键导出的重建键。只修改 OCR、top_k、阈值等当前配置字段时不触发该分支。若重建无法受理，配置事务一起回滚。 [配置判断](../app/api/grpc_server.py#L3647-L3693) · [配置和重建事务](../app/api/grpc_server.py#L3694-L3721)

## 处理与收尾

重建 consumer 启用后使用独立 durable，默认并发为 1。worker 先检查负责嵌入的推理端点，再探测 embedding 维度或使用缺省值；以所选维度重建 Milvus collection，之后重新解析符合条件的文档。摘要生成端点不可用时跳过摘要；缺少无法解析的必要嵌入端点时保留实际失败。 [消费并发](../app/consumers/rebuild_consumer.py#L93-L104) · [嵌入和集合](../app/consumers/rebuild_consumer.py#L443-L527) · [文档处理](../app/consumers/rebuild_consumer.py#L548-L605)

退出时尝试把 KB 从 `rebuilding` 恢复 `active`，再持久化任务结果。当前完成汇总以循环累计的成功和异常文档为准；已返回的每文档调用会增加计数，而解析器也会把部分业务错误直接写成文档 `failed`。判定具体文档是否成功须同时查看文档状态。 [汇总计数](../app/consumers/rebuild_consumer.py#L584-L605) · [恢复及结果](../app/consumers/rebuild_consumer.py#L606-L655) · [单文档失败](../app/services/parse_orchestrator.py#L517-L535)
