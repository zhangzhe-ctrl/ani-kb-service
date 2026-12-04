-- 015_kb_inference_service_id.sql
-- KB 对接真实 Inference 服务（kb-inference-migration-plan.md v4 §一-4）：
--   1. knowledge_bases 新增 default_chat_service_id / default_embedding_service_id
--      （推理服务版本 UUID，可空）。旧列 default_inference_service 保留不删
--      —— 回滚安全：镜像回退旧版时旧列仍可读。
--   2. 新建 kb_inference_service_mapping：旧"模型名"键 → 推理服务版本 UUID
--      的租户内映射。用于兼容旧字段（请求/KB 行）与 v2 在途消息；由回填
--      工具（scripts/backfill_inference_service_ids.py）写入。
-- 幂等：列用 ADD COLUMN IF NOT EXISTS，表用 CREATE TABLE IF NOT EXISTS，
-- 授权可重复执行。仅在 knowledge_bases 存在时加列（重放序守护，同 004）。
DO $$
BEGIN
    IF to_regclass('public.knowledge_bases') IS NOT NULL THEN
        ALTER TABLE knowledge_bases
            ADD COLUMN IF NOT EXISTS default_chat_service_id TEXT,
            ADD COLUMN IF NOT EXISTS default_embedding_service_id TEXT;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS kb_inference_service_mapping (
    tenant_id           UUID NOT NULL,
    served_model_name   TEXT NOT NULL,
    inference_service_id TEXT NOT NULL,
    model_version_id    TEXT,
    resolved_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, served_model_name)
);

GRANT SELECT, INSERT, UPDATE, DELETE ON kb_inference_service_mapping TO ani_app;
