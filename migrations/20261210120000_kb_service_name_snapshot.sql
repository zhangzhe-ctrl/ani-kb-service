-- 20261210120000_kb_service_name_snapshot.sql
-- KB 行快照推理服务展示信息：创建/更新知识库时把 resolver 返回的
-- served_model_name（展示名）与 model_version_id（可追溯版本，仅落库
-- 不外发）随 default_chat_service_id / default_embedding_service_id 一并
-- 快照。旧行两列为空串语义（NULL），前端回退展示 UUID，不做在线回填。
-- 幂等：列用 ADD COLUMN IF NOT EXISTS；仅在 knowledge_bases 存在时加列
-- （重放序守护，同 015）。
DO $$
BEGIN
    IF to_regclass('public.knowledge_bases') IS NOT NULL THEN
        ALTER TABLE knowledge_bases
            ADD COLUMN IF NOT EXISTS default_chat_service_name TEXT,
            ADD COLUMN IF NOT EXISTS default_embedding_service_name TEXT,
            ADD COLUMN IF NOT EXISTS default_chat_service_version_id TEXT,
            ADD COLUMN IF NOT EXISTS default_embedding_service_version_id TEXT;
    END IF;
END $$;
