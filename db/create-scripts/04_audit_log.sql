-- =============================================================================
-- Table: audit_log
-- Purpose : Tamper-evident, append-only audit trail.  Every account lifecycle
--           event and every notification dispatch produces one row.  Rows are
--           inserted exactly once using idempotent logic keyed on audit_id;
--           no UPDATE or DELETE is ever issued against this table.
--
-- Categories : ACCOUNT | NOTIFICATION | SYSTEM
-- =============================================================================

-- ── Drop (safe re-create) ────────────────────────────────────────────────────
DROP TABLE IF EXISTS audit_log;

-- ── audit_log ─────────────────────────────────────────────────────────────────
CREATE TABLE audit_log (
    id              UUID            NOT NULL    DEFAULT gen_random_uuid(),
    audit_id        VARCHAR(36)     NOT NULL,
    event_type      VARCHAR(100)    NOT NULL,
    category        VARCHAR(20)     NOT NULL,
    correlation_id  VARCHAR(36),
    summary         TEXT            NOT NULL,
    actor_id        VARCHAR(100)    NOT NULL,
    occurred_at     TIMESTAMPTZ     NOT NULL,
    persisted_at    TIMESTAMPTZ     NOT NULL,

    CONSTRAINT pk_audit_log
        PRIMARY KEY (id),
    CONSTRAINT uq_audit_log_audit_id
        UNIQUE (audit_id),
    CONSTRAINT chk_audit_log_category
        CHECK (category IN ('ACCOUNT', 'NOTIFICATION', 'SYSTEM'))
);

-- Default list sort (newest first)
CREATE INDEX idx_audit_log_occurred_at
    ON audit_log (occurred_at DESC);

-- Filter: by category with time ordering
CREATE INDEX idx_audit_log_category
    ON audit_log (category, occurred_at DESC);

-- Filter: by event type with time ordering
CREATE INDEX idx_audit_log_event_type
    ON audit_log (event_type, occurred_at DESC);

-- Trace: correlate audit entry back to its originating Kafka event
CREATE INDEX idx_audit_log_correlation_id
    ON audit_log (correlation_id)
    WHERE correlation_id IS NOT NULL;

-- Filter: by actor (service identity / consumer group)
CREATE INDEX idx_audit_log_actor_id
    ON audit_log (actor_id);
