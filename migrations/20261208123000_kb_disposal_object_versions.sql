-- UB-04 (tenant-space v1.1): managed object-version retirement journal.
--
-- DisposeTenantKB must retire every version/delete marker under the original
-- KB range ({kb_id}/), not only the current object names. The per-KB disposal
-- parent gains the fixed scan state from the owner-persistence contract P.1:
--   object_scan_phase / generation / complete_generation / cursor / verified_at
-- and one narrow child table records each physical version identity:
--   (disposal_id, storage_backend_ref, bucket, object_key, object_version_id)
-- is unique regardless of version_kind; UNVERSIONED is the only kind with an
-- empty version id, the literal S3 "null" version stays a VERSION value.
--
-- Idempotent: ADD COLUMN IF NOT EXISTS + named constraint guards. The child
-- table is created once per database replay. Rollback (no production data):
-- DROP TABLE kb_disposal_object_versions; DROP the five parent columns.
ALTER TABLE kb_disposal_items
    ADD COLUMN IF NOT EXISTS object_scan_phase TEXT NOT NULL DEFAULT 'INVENTORY',
    ADD COLUMN IF NOT EXISTS object_scan_generation BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS object_scan_complete_generation BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS object_scan_cursor JSONB NOT NULL
        DEFAULT '{"scope_index": 0, "scope_complete": false}'::jsonb,
    ADD COLUMN IF NOT EXISTS object_verified_at TIMESTAMPTZ;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
         WHERE conname = 'kb_disposal_items_object_scan_phase_check'
    ) THEN
        ALTER TABLE kb_disposal_items
            ADD CONSTRAINT kb_disposal_items_object_scan_phase_check
            CHECK (object_scan_phase IN (
                'INVENTORY', 'DELETE_DATA', 'VERIFY_DATA',
                'DELETE_MARKERS', 'FINAL_SCAN', 'COMPLETE'
            ));
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
         WHERE conname = 'kb_disposal_items_object_scan_generation_check'
    ) THEN
        ALTER TABLE kb_disposal_items
            ADD CONSTRAINT kb_disposal_items_object_scan_generation_check
            CHECK (
                object_scan_generation >= 0
                AND object_scan_complete_generation >= 0
                AND object_scan_complete_generation <= object_scan_generation
            );
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
         WHERE conname = 'kb_disposal_items_id_tenant_kb_key'
    ) THEN
        ALTER TABLE kb_disposal_items
            ADD CONSTRAINT kb_disposal_items_id_tenant_kb_key
            UNIQUE (id, tenant_id, kb_id);
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS kb_disposal_object_versions (
    id                    UUID NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY,
    disposal_id           UUID NOT NULL,
    tenant_id             UUID NOT NULL,
    kb_id                 UUID NOT NULL,
    storage_backend_ref   TEXT NOT NULL,
    bucket                TEXT NOT NULL,
    object_key            TEXT NOT NULL,
    version_kind          TEXT NOT NULL
        CHECK (version_kind IN ('UNVERSIONED', 'VERSION', 'DELETE_MARKER')),
    object_version_id     TEXT NOT NULL,
    phase                 TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (phase IN ('PENDING', 'DELETE_ACKED', 'DELETED', 'BLOCKED')),
    first_seen_generation BIGINT NOT NULL,
    last_seen_generation  BIGINT NOT NULL,
    last_error            TEXT,
    deleted_observed_at   TIMESTAMPTZ,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT kb_disposal_object_versions_identity_key
        UNIQUE (disposal_id, storage_backend_ref, bucket, object_key,
                object_version_id),
    -- tenant_id/kb_id cannot be rebound to another parent row.
    CONSTRAINT kb_disposal_object_versions_parent_fk
        FOREIGN KEY (disposal_id, tenant_id, kb_id)
        REFERENCES kb_disposal_items(id, tenant_id, kb_id)
        ON DELETE RESTRICT,
    CONSTRAINT kb_disposal_object_versions_generation_check
        CHECK (
            first_seen_generation > 0
            AND last_seen_generation >= first_seen_generation
        ),
    CONSTRAINT kb_disposal_object_versions_version_id_check
        CHECK (
            (version_kind = 'UNVERSIONED' AND object_version_id = '')
            OR (version_kind <> 'UNVERSIONED' AND object_version_id <> '')
        ),
    CONSTRAINT kb_disposal_object_versions_deleted_check
        CHECK (phase <> 'DELETED' OR deleted_observed_at IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS idx_kb_disposal_object_versions_pending
    ON kb_disposal_object_versions(disposal_id, phase, id);

-- Application role access (same convention as all kb business tables).
GRANT SELECT, INSERT, UPDATE, DELETE ON kb_disposal_object_versions TO ani_app;
