-- S3-KB-CONTROL (tenant-space v1.8.4): KB asset stop-write and disposition
-- control plane. Tables live in the KB-owned database; no Gov cross-library
-- parent table is referenced.
--
-- Scope of this migration:
--   - kb_tenant_fences: one durable fence per (tenant_id, scope_key). The
--     first FenceTenantKB freezes the close operation + disposition policy.
--   - kb_tenant_commands: idempotent lifecycle command records (Fence/Drain/
--     Dispose), including the immutable request payload snapshot.
--   - kb_upload_issues: every presigned PUT issuance is registered before the
--     URL is returned; Drain waits until the last signed window is quiescent.
--   - kb_tenant_work: active KB_CREATE/PARSE/REBUILD/QUERY/UPLOAD_ISSUE work,
--     with KB_CREATE-specific target identity and recovery columns.
--   - kb_outbox_events.cancelled_at: Fence marks never-dispatched events as
--     cancelled instead of deleting the NATS stream or silently publishing.
--
-- Idempotent: CREATE TABLE/INDEX IF NOT EXISTS + guarded ALTER.
-- Rollback (no production data): DROP the four tables, drop cancelled_at.
CREATE TABLE IF NOT EXISTS kb_tenant_fences (
    tenant_id          UUID NOT NULL,
    scope_key          TEXT NOT NULL,
    state              TEXT NOT NULL DEFAULT 'OPEN'
        CHECK (state IN ('OPEN', 'CLOSING', 'CLOSED')),
    close_operation_id UUID,
    disposition        TEXT
        CHECK (disposition IS NULL OR disposition IN ('RETAIN', 'PURGE')),
    retention_ref      TEXT,
    retention_until    TIMESTAMPTZ,
    fenced_at          TIMESTAMPTZ,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, scope_key),
    -- A non-OPEN fence always carries the total CLOSE operation and the
    -- disposition frozen by the first Fence.
    CONSTRAINT kb_tenant_fences_closing_identity_check
        CHECK (
            state = 'OPEN'
            OR (close_operation_id IS NOT NULL AND disposition IS NOT NULL)
        )
);

CREATE TABLE IF NOT EXISTS kb_tenant_commands (
    command_id       UUID PRIMARY KEY,
    tenant_id        UUID NOT NULL,
    scope            TEXT NOT NULL,
    operation_id     UUID NOT NULL,
    action           TEXT NOT NULL
        CHECK (action IN ('FENCE', 'DRAIN', 'DISPOSE')),
    input_fingerprint BYTEA NOT NULL,
    request_payload  JSONB NOT NULL,
    phase            TEXT NOT NULL DEFAULT 'ACCEPTED'
        CHECK (phase IN ('ACCEPTED', 'RUNNING', 'SUCCEEDED', 'BLOCKED',
                         'REVIEW', 'CANCELLED', 'TERMINATED')),
    owner_phase      TEXT,
    effect           TEXT
        CHECK (effect IS NULL OR effect IN ('PREPARED', 'FENCED', 'DRAINED',
                                            'RETAINED', 'RETIRED', 'SETTLED')),
    reason_code      TEXT NOT NULL DEFAULT '',
    reason_message   TEXT NOT NULL DEFAULT '',
    retryable        BOOLEAN NOT NULL DEFAULT TRUE,
    result_ref       TEXT,
    cursor           TEXT,
    observed_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_kb_tenant_commands_tenant_action
    ON kb_tenant_commands(tenant_id, action, operation_id);
CREATE INDEX IF NOT EXISTS idx_kb_tenant_commands_active
    ON kb_tenant_commands(action, phase)
    WHERE phase IN ('ACCEPTED', 'RUNNING', 'BLOCKED', 'REVIEW');

CREATE TABLE IF NOT EXISTS kb_upload_issues (
    issue_id    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id   UUID NOT NULL,
    kb_id       UUID NOT NULL,
    doc_id      UUID NOT NULL,
    object_key  TEXT NOT NULL,
    issued_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at  TIMESTAMPTZ NOT NULL,
    state       TEXT NOT NULL DEFAULT 'RESERVED'
        CHECK (state IN ('RESERVED', 'ISSUED', 'UNKNOWN', 'QUIESCED'))
);
-- Drain/Check look only at non-quiesced issues for one tenant, ordered by
-- their remaining signed window.
CREATE INDEX IF NOT EXISTS idx_kb_upload_issues_tenant_state_expires
    ON kb_upload_issues(tenant_id, state, expires_at);

CREATE TABLE IF NOT EXISTS kb_tenant_work (
    work_id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           UUID NOT NULL,
    kind                TEXT NOT NULL
        CHECK (kind IN ('KB_CREATE', 'PARSE', 'REBUILD', 'QUERY', 'UPLOAD_ISSUE')),
    -- Stable original identity: KB_CREATE uses the original kb_id; PARSE/
    -- REBUILD/QUERY use the original task/request id; UPLOAD_ISSUE uses the
    -- issue id.
    original_id         TEXT NOT NULL,
    owner_id            TEXT,
    epoch               BIGINT NOT NULL DEFAULT 0,
    state               TEXT NOT NULL DEFAULT 'ACCEPTED'
        CHECK (state IN ('ACCEPTED', 'RUNNING', 'CLOSING', 'DONE', 'UNKNOWN')),
    close_command_id    UUID,
    lease_until         TIMESTAMPTZ,
    result              JSONB,
    -- KB_CREATE-specific target identity (fixed once at acceptance).
    kb_id               UUID,
    original_operation_id UUID,
    idempotency_key     TEXT,
    request_fingerprint BYTEA,
    vector_backend_ref  TEXT,
    collection_name     TEXT,
    create_stage        TEXT
        CHECK (create_stage IS NULL OR create_stage IN (
            'KB_RECORDED', 'DIMENSION_PROBE', 'CREATE_DISPATCHING',
            'CREATE_UNKNOWN', 'COLLECTION_PRESENT', 'METADATA_RECORDED',
            'CANCELLED_BEFORE_CREATE')),
    dimension           INT,
    create_attempt_count BIGINT NOT NULL DEFAULT 0,
    create_outcome      TEXT
        CHECK (create_outcome IS NULL OR create_outcome IN (
            'NOT_ATTEMPTED', 'PRESENT', 'ABSENT', 'UNKNOWN')),
    observed_at         TIMESTAMPTZ,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tenant_id, kind, original_id),
    CONSTRAINT kb_tenant_work_kb_create_identity_check
        CHECK (
            (kind = 'KB_CREATE'
             AND kb_id IS NOT NULL
             AND original_operation_id IS NOT NULL
             AND idempotency_key IS NOT NULL
             AND request_fingerprint IS NOT NULL
             AND vector_backend_ref IS NOT NULL
             AND collection_name IS NOT NULL
             AND create_stage IS NOT NULL
             AND create_outcome IS NOT NULL)
            OR
            (kind <> 'KB_CREATE'
             AND kb_id IS NULL
             AND original_operation_id IS NULL
             AND idempotency_key IS NULL
             AND request_fingerprint IS NULL
             AND vector_backend_ref IS NULL
             AND collection_name IS NULL
             AND create_stage IS NULL
             AND dimension IS NULL
             AND create_attempt_count = 0
             AND create_outcome IS NULL
             AND observed_at IS NULL)
        )
);

CREATE INDEX IF NOT EXISTS idx_kb_tenant_work_active
    ON kb_tenant_work(tenant_id, state)
    WHERE state IN ('ACCEPTED', 'RUNNING', 'CLOSING');
CREATE INDEX IF NOT EXISTS idx_kb_tenant_work_close_command
    ON kb_tenant_work(close_command_id)
    WHERE close_command_id IS NOT NULL;

-- Fence marks never-dispatched outbox events as cancelled. Published events
-- and the NATS stream itself are never deleted by the close path.
ALTER TABLE kb_outbox_events
    ADD COLUMN IF NOT EXISTS cancelled_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_kb_outbox_pending_live
    ON kb_outbox_events(created_at)
    WHERE NOT published AND cancelled_at IS NULL;

-- Application role access (same convention as all kb business tables).
GRANT SELECT, INSERT, UPDATE, DELETE ON kb_tenant_fences TO ani_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON kb_tenant_commands TO ani_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON kb_upload_issues TO ani_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON kb_tenant_work TO ani_app;
