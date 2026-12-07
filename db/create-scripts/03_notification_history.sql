-- =============================================================================
-- Table: notification_history
-- Purpose : Persists every notification dispatched by the notification
--           consumer.  Idempotent: event_id is unique, so duplicate Kafka
--           messages produce no second row.
--
-- Channels   : EMAIL | SMS | PUSH
-- Statuses   : PENDING → SENT | FAILED | SKIPPED
-- Event types: ACCOUNT_PENDING | ACCOUNT_ACTIVE | ACCOUNT_DORMANT |
--              ACCOUNT_FROZEN  | ACCOUNT_SUSPENDED | ACCOUNT_CLOSED
-- =============================================================================

-- ── Drop (safe re-create) ────────────────────────────────────────────────────
DROP TABLE IF EXISTS notification_history;

-- ── notification_history ──────────────────────────────────────────────────────
CREATE TABLE notification_history (
    id              UUID            NOT NULL    DEFAULT gen_random_uuid(),
    event_id        VARCHAR(36)     NOT NULL,
    correlation_id  VARCHAR(36),
    event_type      VARCHAR(50)     NOT NULL,
    channel         VARCHAR(20)     NOT NULL,
    status          VARCHAR(20)     NOT NULL    DEFAULT 'PENDING',
    account_id      VARCHAR(36)     NOT NULL,
    account_number  VARCHAR(30)     NOT NULL,
    customer_id     VARCHAR(30)     NOT NULL,
    recipient_email VARCHAR(254),
    recipient_name  VARCHAR(200),
    recipient_phone VARCHAR(20),
    error_message   TEXT,
    occurred_at     TIMESTAMPTZ     NOT NULL,
    processed_at    TIMESTAMPTZ     NOT NULL,

    CONSTRAINT pk_notification_history
        PRIMARY KEY (id),
    CONSTRAINT uq_notification_history_event_id
        UNIQUE (event_id),
    CONSTRAINT chk_notification_history_channel
        CHECK (channel IN ('EMAIL', 'SMS', 'PUSH')),
    CONSTRAINT chk_notification_history_status
        CHECK (status IN ('PENDING', 'SENT', 'FAILED', 'SKIPPED')),
    CONSTRAINT chk_notification_history_event_type
        CHECK (event_type IN (
            'ACCOUNT_PENDING',
            'ACCOUNT_ACTIVE',
            'ACCOUNT_DORMANT',
            'ACCOUNT_FROZEN',
            'ACCOUNT_SUSPENDED',
            'ACCOUNT_CLOSED'
        ))
);

-- Account lookups
CREATE INDEX idx_notification_history_account_number
    ON notification_history (account_number);

CREATE INDEX idx_notification_history_account_id
    ON notification_history (account_id);

-- Default list sort (newest first)
CREATE INDEX idx_notification_history_processed_at
    ON notification_history (processed_at DESC);

-- Filter: show only actionable rows in monitoring
CREATE INDEX idx_notification_history_status
    ON notification_history (status)
    WHERE status IN ('PENDING', 'FAILED');

-- Filter: by event type with time ordering
CREATE INDEX idx_notification_history_event_type
    ON notification_history (event_type, processed_at DESC);
