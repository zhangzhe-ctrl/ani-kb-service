---
type: "reference"
title: "KB 与 RAG 部署及校验"
description: "说明两个部署模板的关键资源、数据库前提与验证入口"
tags: ["ani-kb-service", "deployment"]
verified:
  - by: openwiki/0.9.0
    at: 2026-11-28T07:42:58.276Z
sources:
  - id: openwiki-source-58aa824bdfbc63281b4f28c8
    resource: repo://deploy/init-scripts/kb-pg/00_kb_dedicated_roles.sql
  - id: openwiki-source-79419e92d1a6db9c172371bf
    resource: repo://deploy/kubernetes/kb.yaml.template
  - id: openwiki-source-bb1ebe868e35e9e500714501
    resource: repo://Dockerfile
  - id: openwiki-source-012f2c78e3b1446dfc35803f
    resource: repo://Makefile
  - id: openwiki-source-4b4ef053e34376d3efdd6bb0
    resource: repo://migrations/011_kb_b_layer_tables_baseline.sql
  - id: openwiki-source-f21fb151e1ab0abc629733d3
    resource: repo://rag-engine/Dockerfile
  - id: openwiki-source-00dbd81b6584f32681833a42
    resource: repo://rag-engine/Makefile
generated: { by: "codex", at: "2026-11-28T07:42:58.276Z" }
---

# KB 与 RAG 部署及校验

仓库正式 Kubernetes 模板包含 KB 和 rag-engine 的 ConfigMap、Service、Deployment。两组件有独立镜像占位及环境引用，配置模板为每个部署挂载需要的 CA。KB Service 暴露 gRPC 50053 和 Admin 8002；RAG Service 只暴露 gRPC 50052，其容器的 HTTP 8001 用于探针。 [服务端口](../deploy/kubernetes/kb.yaml.template#L66-L99) · [KB 容器](../deploy/kubernetes/kb.yaml.template#L101-L180) · [RAG 容器](../deploy/kubernetes/kb.yaml.template#L183-L258)

KB 镜像以 Python 3.11 安装根目录依赖、用非 root 用户执行 `main.py`；RAG 镜像从其子目录的依赖构建，另外安装解析 wheel 需要的系统依赖，两者入口各自声明。模板依赖专用 PostgreSQL 初始化角色与 KB schema，角色初始化和迁移由仓库独立 SQL 管理。 [KB 镜像](../Dockerfile#L3-L22) · [RAG 镜像](../rag-engine/Dockerfile#L2-L18) · [数据库初始化](../deploy/init-scripts/kb-pg/00_kb_dedicated_roles.sql#L9-L35) · [KB 迁移](../migrations/011_kb_b_layer_tables_baseline.sql#L46-L134)

校验入口分组件。根目录 `make test` 执行 lint、SQL 集中化、PG 初始化一致性、迁移和 pytest；`rag-engine/` 的 `make test` 校验 Python 编译、双侧 proto pin、Dockerfile 与 pytest。构建分别使用各自 Dockerfile。 [KB Makefile](../Makefile#L57-L101) · [RAG Makefile](../rag-engine/Makefile#L57-L100)

运行配置和探针的语义见[配置参考](configuration.md)和[进程与就绪](runtime.md)。
