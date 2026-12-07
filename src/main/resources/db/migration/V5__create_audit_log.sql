CREATE TABLE audit_log (
    id              UUID         NOT NULL DEFAULT gen_random_uuid(),
    audit_id        VARCHAR(36)  NOT NULL,
    event_type      VARCHAR(100) NOT NULL,
    category        VARCHAR(20)  NOT NULL,
    correlation_id  VARCHAR(36),
    summary         TEXT         NOT NULL,
    actor_id        VARCHAR(100) NOT NULL,
    occurred_at     TIMESTAMPTZ  NOT NULL,
    persisted_at    TIMESTAMPTZ  NOT NULL,

    CONSTRAINT pk_audit_log
        PRIMARY KEY (id),
    CONSTRAINT uq_audit_log_audit_id
        UNIQUE (audit_id),
    CONSTRAINT chk_audit_log_category
        CHECK (category IN ('ACCOUNT', 'NOTIFICATION', 'SYSTEM'))
);

CREATE INDEX idx_audit_log_occurred_at
    ON audit_log (occurred_at DESC);
CREATE INDEX idx_audit_log_category
    ON audit_log (category, occurred_at DESC);
CREATE INDEX idx_audit_log_event_type
    ON audit_log (event_type, occurred_at DESC);
CREATE INDEX idx_audit_log_correlation_id
    ON audit_log (correlation_id)
    WHERE correlation_id IS NOT NULL;
CREATE INDEX idx_audit_log_actor_id
    ON audit_log (actor_id);
