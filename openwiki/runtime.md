---
type: "concept"
title: "KB 进程与就绪"
description: "说明 KB 与 RAG 的实际进程、事件循环和探针状态"
tags: ["ani-kb-service", "runtime"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:42:58.276Z
sources:
  - id: openwiki-source-833e692518af9eeaf8564cc6
    resource: repo://main.py
  - id: openwiki-source-41b1947ebb0fcdca40366995
    resource: repo://rag-engine/main.py
generated: { by: "codex", at: "2026-11-28T07:42:58.276Z" }
---

# KB 进程与就绪

KB 容器启动 `python main.py`。进程内，Uvicorn 提供 FastAPI 运维路由，gRPC listener 注册 KBService，当前监听器使用应用内明文 gRPC，并用线程池接请求。业务 handler 将协程安排在专用 asyncio loop，连接独立的 PostgreSQL pool；outbox 和解析、重建消费者使用 Uvicorn loop 上的另一个 pool。 [镜像入口](../Dockerfile#L18-L22) · [gRPC listener](../main.py#L228-L253) · [启动流程](../main.py#L257-L274) · [RPC 桥接](../app/api/grpc_server.py#L67-L107)

各 loop 各有 rag-engine 与 Inference resolver 客户端，query 侧工厂负责组装 RetrieveService。如果 NATS 初始连接超时，消费者和 dispatcher 在该次进程生命周期中没有启动，KB 仍建立 gRPC，已写入 outbox 的任务等待下一次成功启动。已建立的 NATS 连接后续可继续重连。 [NATS 初始化与重连](../main.py#L138-L191) · [消费者与 dispatcher 接线](../main.py#L272-L322) · [任务和查询工厂](../main.py#L383-L457)

运维 HTTP 的 `/health` 返回基本存活，`/readyz` 通过 JSON 的 `status` 表示 `ok/degraded`。实际判断检查 gRPC DB pool、dispatcher 对象与 gRPC server，其他组件和 NATS、Valkey、RAG、Milvus、RustFS 探测结果另行回显。另有 `/metrics` 和 `/debug/tasks` 路由。独立 rag-engine 的 `/health` 在 gRPC server 未建立时明确返回 HTTP 503。 [KB liveness 与 debug](../main.py#L552-L582) · [就绪与依赖](../main.py#L587-L655) · [metrics](../main.py#L691-L704) · [RAG health](../rag-engine/main.py#L62-L76)

部署服务、端口和探针见[部署与校验](deployment.md)，任务消费见[后台任务与投递](tasks.md)。
