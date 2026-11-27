# KB 部署文件

将需要填写现场值的 `.template` 复制到运维工作目录，填写后按对应说明部署。

| 目录 | 什么时候用 |
| --- | --- |
| [`kubernetes/`](kubernetes/README.md) | 安装或更新 kb-service 与 rag-engine。主清单是 `kb.yaml.template`，敏感凭据在 `secrets.yaml.template` |
| [`init-scripts/kb-pg/`](init-scripts/kb-pg/00_kb_dedicated_roles.sql) | kb 专属 PostgreSQL 首次初始化的角色基线（挂载到 `docker-entrypoint-initdb.d`；与 `migrations/000` 一致，由 `make validate-pg-init-consistency` 门禁保证） |
