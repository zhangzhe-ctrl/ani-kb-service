-- S3-KB-DATA (tenant-space v1.8.4): persistent per-KB disposal targets.
--
-- Ordinary DeleteKB and the tenant-close DisposeTenantKB share this journal.
-- The external target identity is saved BEFORE the catalog cascade deletes
-- kb_documents/kb_sessions/kb_chunks, so a later tenant close can finish the
-- vector/object cleanup even when the original catalog rows are gone.
--
-- One row per KB (tenant_id, kb_id). The row keeps:
--   - the exact Milvus collection target and how it was established
--     (KB_ROW / KB_CREATE / VERIFIED_LEGACY / NONE_CONFIRMED);
--   - the exact object prefix ({kb_id}/);
--   - three independent phase columns so a DB cascade cannot hide a failed
--     Milvus/object cleanup;
--   - a non-sensitive source snapshot of the catalog row for recovery.
--
-- The table is in the KB-owned database; no Gov cross-library parent table is
-- referenced. Idempotent: CREATE TABLE/INDEX IF NOT EXISTS.
-- Rollback (no production data): DROP TABLE kb_disposal_items.
CREATE TABLE IF NOT EXISTS kb_disposal_items (
    tenant_id                UUID NOT NULL,
    kb_id                    UUID NOT NULL,
    id                       UUID NOT NULL DEFAULT gen_random_uuid() UNIQUE,
    -- First lifecycle operation that established the disposal. Ordinary
    -- foreground DeleteKB has no lifecycle command id (NULL); the close
    -- association is stored separately in tenant_close_command_id.
    command_id               UUID,
    tenant_close_command_id  UUID,
    -- Exact external collection target. NULL while a legacy target is still
    -- unresolved (never treat NULL as an empty collection).
    vector_store_id          TEXT,
    vector_backend_ref       TEXT,
    vector_identity_source   TEXT
        CHECK (vector_identity_source IS NULL OR vector_identity_source IN (
            'KB_ROW', 'KB_CREATE', 'VERIFIED_LEGACY', 'NONE_CONFIRMED')),
    vector_original_work_id  UUID,
    vector_create_outcome    TEXT NOT NULL DEFAULT 'UNKNOWN'
        CHECK (vector_create_outcome IN ('PRESENT', 'ABSENT', 'UNKNOWN')),
    vector_target_checked_at TIMESTAMPTZ,
    object_prefix            TEXT NOT NULL,
    storage_backend_ref      TEXT,
    disposition              TEXT NOT NULL
        CHECK (disposition IN ('RETAIN', 'PURGE')),
    catalog_phase            TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (catalog_phase IN ('PENDING', 'RUNNING', 'DONE', 'BLOCKED')),
    vector_phase             TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (vector_phase IN ('PENDING', 'RUNNING', 'DONE', 'BLOCKED')),
    object_phase             TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (object_phase IN ('PENDING', 'RUNNING', 'DONE', 'BLOCKED')),
    -- Only non-sensitive metadata needed to recover/restore the catalog row
    -- (no document content, URL, token or credential).
    source_snapshot          JSONB NOT NULL DEFAULT '{}'::jsonb,
    last_error               TEXT,
    result_ref               TEXT,
    created_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, kb_id)
);

-- Drain/Dispose observation scans one close command's unfinished object and
-- vector sides without a full-table scan.
CREATE INDEX IF NOT EXISTS idx_kb_disposal_items_close_phases
    ON kb_disposal_items(tenant_close_command_id, object_phase, vector_phase);

CREATE INDEX IF NOT EXISTS idx_kb_disposal_items_tenant
    ON kb_disposal_items(tenant_id, updated_at);

-- Application role access (same convention as all kb business tables).
GRANT SELECT, INSERT, UPDATE, DELETE ON kb_disposal_items TO ani_app;
