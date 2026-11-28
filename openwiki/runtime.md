---
type: "reference"
title: "进程与部署"
description: "说明两个进程的入口、事件循环、依赖和健康信号"
tags: ["ani-kb-service", "runtime"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:15:54.914Z
sources:
  - id: openwiki-source-1040945f5d802682e6971c01
    resource: repo://app/core/config.py
  - id: openwiki-source-bb1ebe868e35e9e500714501
    resource: repo://Dockerfile
  - id: openwiki-source-833e692518af9eeaf8564cc6
    resource: repo://main.py
  - id: openwiki-source-41b1947ebb0fcdca40366995
    resource: repo://rag-engine/main.py
generated: { by: "codex", at: "2026-11-28T07:15:54.914Z" }
---

# 进程与部署

KB 容器用 Python 3.11 运行 `python main.py`。同进程启用 FastAPI 运维 HTTP 和同步 gRPC listener；部署配置声明端口 8002 和 50053，gRPC 使用 `settings.grpc_port`。gRPC 业务使用专用 asyncio loop 上的 PostgreSQL pool，outbox 和消费者使用 Uvicorn loop 上的另一个 pool。查询和消费者对 rag-engine、Inference resolver 各用独立客户端，以适配各自事件循环。 [镜像入口](../Dockerfile#L3-L22) · [gRPC 入口](../main.py#L228-L253) · [启动顺序](../main.py#L257-L274) · [客户端装配](../main.py#L405-L446) · [HTTP 入口](../main.py#L732-L740)

启动先尝试连接 NATS，连接存在时先订阅解析消费者，在 `KB_REBUILD_CONSUMER_ENABLED` 打开时启动 rebuild consumer，再启动 outbox dispatcher。Dispatcher 把 `kb.rebuild` 事件发到独立主题，其他事件走解析主题。KB 的数据依赖包括 PostgreSQL、RustFS 对象、Milvus 向量、NATS 和 Valkey 会话缓存。 [解析消费者装配](../main.py#L272-L329) · [重建消费者](../main.py#L331-L381) · [缺省开关](../app/core/config.py#L138-L145) · [dispatcher](../main.py#L383-L404) · [依赖探针](../main.py#L622-L655)

## 部署与状态

正式模板声明 KB 和 rag-engine 的独立 Service、Deployment、镜像占位、端口和探针。KB 的 `/health` 是存活；`/readyz` 用响应体的 `status` 区分 `ok` 和 `degraded`，由 gRPC DB pool、dispatcher 和 gRPC listener 决定。NATS、Valkey、rag-engine、Milvus 和 RustFS 状态作为依赖细节回显。rag-engine 的 `/health` 在其 gRPC 未启动时返回 503。 [部署模板](../deploy/kubernetes/kb.yaml.template#L66-L154) · [KB 就绪](../main.py#L587-L655) · [RAG 就绪](../rag-engine/main.py#L62-L76)

仓库的 `make test` 串联 lint、架构与迁移检查和 pytest。另有 `rag-engine/Makefile` 管理独立组件。 [KB 检查入口](../Makefile#L60-L95) · [RAG 检查入口](../rag-engine/Makefile)

异步运行时见[文档与异步任务](ingestion.md)，模型执行端见 [RAG Engine](rag-engine.md)。
