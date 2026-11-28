---
okf_version: "0.2"
---

# 文件

- [KB 与 RAG 配置参考](configuration.md) - 定位两个进程的配置读源、依赖地址、流量与缺省行为
- [知识库生命周期与数据](data.md) - 解释建库、删除、配置与存储职责
- [KB 与 RAG 部署及校验](deployment.md) - 说明两个部署模板的关键资源、数据库前提与验证入口
- [文档直传、解析与索引](ingestion.md) - 从 RustFS 直传到向量、块、重解析和删除的正常链路
- [KB 问答、模型端点与检索](query.md) - 解释 Query/Retrieve 从 KB 配置到检索和生成的真实路径
- [KB 源码导航](quickstart.md) - 按业务任务找到 KB 与 RAG 的实现
- [RAG Engine 解析与模型服务](rag-engine.md) - 说明独立 stateless RPC 的输入、输出、模型与错误
- [知识库重建与配置变更](rebuild.md) - 说明重建受理锁、触发配置、集合创建和最终状态
- [KB 进程与就绪](runtime.md) - 说明 KB 与 RAG 的实际进程、事件循环和探针状态
- [KB 会话、消息与引用](sessions.md) - 介绍会话持久化、缓存窗口、消息分页和来源投影
- [KB 后台任务与投递](tasks.md) - 解释任务记录、outbox、JetStream 和消费结果的持久边界
- [租户范围、权限与审计](tenant.md) - 说明租户隔离的 SQL、关系约束和权限记录职责
