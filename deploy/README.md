# KB 部署文件

将需要填写现场值的 `.template` 复制到运维工作目录，填写后按对应说明部署。

| 目录 | 什么时候用 |
| --- | --- |
| [`kubernetes/`](kubernetes/README.md) | 安装或更新 kb-service 与 rag-engine。主清单是 `kb.yaml.template`，敏感凭据在 `secrets.yaml.template` |
| [`init-scripts/kb-pg/`](init-scripts/kb-pg/00_kb_dedicated_roles.sql) | KB 专属数据库唯一的角色准备 SQL。首次初始化可挂载到 `docker-entrypoint-initdb.d` |


## 数据库迁移

支持独立 PostgreSQL 实例或平台实例中的 KB 专属数据库。使用受保护的 libpq 服务配置选择管理连接，以 PGSERVICE 运行唯一[角色准备 SQL](init-scripts/kb-pg/00_kb_dedicated_roles.sql)。不把含密码的 DSN 写入命令参数。正式 Atlas 使用具备目标对象 DDL/授权能力的迁移 LOGIN。若采用 ani_migrator 作为对象 owner，由平台授予迁移 LOGIN 对该角色的资格，并保证每条 Atlas 连接实际以该 owner 执行。以 session_user、current_user 和真实对象 owner 核对。ani_app_user 通过 ani_app 使用业务权限。迁移记录 schema 为 atlas_kb，平台准备其创建权限或预建并授予迁移身份管理权。目标需包含 pg_trgm。

从固定发布提交的只读根目录使用 Atlas Community v1.3.0，安全注入 `ATLAS_DATABASE_URL`。

~~~bash
export ATLAS_NO_UPDATE_NOTIFIER=1
: "${ATLAS_DATABASE_URL:?set the actual migration login DSN}"
atlas migrate validate --dir file://migrations &&
atlas migrate apply --env app --tx-mode file &&
atlas migrate status --env app
~~~

新库跑完全部业务历史后，用实际 ani_app_user 验证业务表与序列权限，再启动应用。固定基线为 1e9544359b6f4e6f1a0668f11024ef6ff2f0ac79 的 017。无 Atlas 存量在核验已完成的完整数字前缀 B 后，先校验同一原始目录，再用 `atlas migrate apply --env app --tx-mode file --baseline B` 接管。已有记录按实际账本直接继续。角色准备独立执行。

开发时将 `ATLAS_DEV_URL` 指向角色及扩展条件齐备的独立可丢弃环境。新增迁移用 `atlas migrate new change_name --env app`，更新源 `atlas.sum` 后分别运行 `make validate-migrations` 和 `atlas migrate validate --env app --dev-url "$ATLAS_DEV_URL"`。
