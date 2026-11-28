---
type: "reference"
title: "KB 与 RAG 配置参考"
description: "定位两个进程的配置读源、依赖地址、流量与缺省行为"
tags: ["ani-kb-service", "configuration"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:42:58.276Z
sources:
  - id: openwiki-source-1040945f5d802682e6971c01
    resource: repo://app/core/config.py
  - id: openwiki-source-14e36a5d6d25249d0fdfecef
    resource: repo://app/object_store/rustfs_client.py
  - id: openwiki-source-833e692518af9eeaf8564cc6
    resource: repo://main.py
  - id: openwiki-source-7c192c16d8ca4fc0c40926bf
    resource: repo://rag-engine/app/core/config.py
  - id: openwiki-source-1fe7dff051c91f65ff67e60b
    resource: repo://rag-engine/app/grpc/server.py
generated: { by: "codex", at: "2026-11-28T07:42:58.276Z" }
---

# KB 与 RAG 配置参考

KB 和 rag-engine 各使用自身进程的 Pydantic Settings，分别从本组件根目录的 `.env` 以及环境变量读值。Kubernetes 模板使用各自的 ConfigMap 和 Secret 注入。 [KB 设置路径](../app/core/config.py#L20-L39) · [KB Settings](../app/core/config.py#L169-L187) · [RAG Settings](../rag-engine/app/core/config.py#L41-L89) · [部署注入](../deploy/kubernetes/kb.yaml.template#L124-L132) · [RAG 注入](../deploy/kubernetes/kb.yaml.template#L206-L213)

| 组 | KB 配置及实际作用 |
| --- | --- |
| PostgreSQL 与监听器 | `DATABASE_URL` 为两个 PostgreSQL pool 提供连接地址，`GRPC_PORT` 缺省 50053，Uvicorn 入口使用 8002。 [启动配置](../app/core/config.py#L25-L39) · [HTTP 端口](../main.py#L732-L740) |
| 依赖 RPC | `RAG_ENGINE_GRPC_ADDR` 指向解析、嵌入与生成，`INFERENCE_SERVICE_GRPC_ADDR` 指向内部模型端点解析。 [RPC 设置](../app/core/config.py#L37-L47) · [Inference 地址](../app/core/config.py#L96-L107) |
| 对象与向量 | `RUSTFS_ENDPOINT` 用于内部 stat 和下载，`RUSTFS_PUBLIC_ENDPOINT` 用于对外 presign；另有 bucket、region、TTL 和凭据变量。Milvus 配置包括地址、连接 token 与超时。 [对象和向量设置](../app/core/config.py#L44-L95) · [对象客户端](../app/object_store/rustfs_client.py#L151-L175) |
| 消费与缓存 | 解析/重建各有主题与 durable；代码的 `KB_REBUILD_CONSUMER_ENABLED` 缺省关闭。Valkey URL 也接受 REDIS_URL 别名，缓存可降级。 [NATS 和 Valkey 设置](../app/core/config.py#L107-L154) |
| 计算默认值 | 建库时请求 embedding 模型缺省才读 `KB_EMBEDDING_MODEL`；collection 维度探测失效时读 `KB_EMBEDDING_DIM`。 [默认值使用](../app/api/grpc_server.py#L397-L411) · [维度](../app/api/grpc_server.py#L466-L495) |

RAG 另有 `GRPC_BIND_ADDR`、嵌入与 vLLM 模型、窗口等设置；实际 Embed 非空请求和 Generate 两类 RPC 要求调用方提供自己的 runtime endpoint。 [RAG 配置](../rag-engine/app/core/config.py#L59-L89) · [Embed/Generate](../rag-engine/app/grpc/server.py#L268-L346) · [GenerateStream](../rag-engine/app/grpc/server.py#L388-L410)
