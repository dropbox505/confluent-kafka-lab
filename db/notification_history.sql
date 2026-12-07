-- =============================================================================
-- notification_history
-- =============================================================================
-- Stores every notification lifecycle event dispatched by the notification
-- consumer service after a Kafka account event is committed.
--
-- Design notes
-- ------------
-- * event_id is the idempotency key (Kafka header "eventId").
--   INSERT … ON CONFLICT (event_id) DO NOTHING ensures exactly-once storage.
-- * A row is first inserted with status = 'PENDING' by insertIfAbsent().
--   After dispatch the status is updated to 'SENT', 'FAILED', or 'SKIPPED'.
-- * Each account event produces one notification row per enabled channel
--   (EMAIL, SMS, PUSH). Channel event IDs are derived deterministically so
--   replays are idempotent.
-- * recipient_phone is populated only for SMS notifications.
-- * error_message is populated only when status = 'FAILED'.
-- =============================================================================

CREATE TABLE notification_history (
    -- surrogate primary key
    id              UUID         NOT NULL DEFAULT gen_random_uuid(),

    -- idempotency / correlation
    event_id        VARCHAR(36)  NOT NULL,
    correlation_id  VARCHAR(36),

    -- event classification
    event_type      VARCHAR(50)  NOT NULL,
    channel         VARCHAR(20)  NOT NULL,
    status          VARCHAR(20)  NOT NULL DEFAULT 'PENDING',

    -- account reference (denormalised for query performance)
    account_id      VARCHAR(36)  NOT NULL,
    account_number  VARCHAR(30)  NOT NULL,
    customer_id     VARCHAR(30)  NOT NULL,

    -- recipient details
    recipient_email VARCHAR(254),
    recipient_name  VARCHAR(200),
    recipient_phone VARCHAR(20),

    -- error detail (populated only on FAILED)
    error_message   TEXT,

    -- timestamps
    occurred_at     TIMESTAMPTZ  NOT NULL,
    processed_at    TIMESTAMPTZ  NOT NULL,

    -- -------------------------------------------------------------------------
    -- Constraints
    -- -------------------------------------------------------------------------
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

-- -------------------------------------------------------------------------
-- Indexes
-- -------------------------------------------------------------------------

-- Primary access path: look up by event_id (idempotency + detail page)
-- Covered by the UNIQUE constraint above — no separate index needed.

-- Browse all notifications for one account
CREATE INDEX idx_notification_history_account_number
    ON notification_history (account_number);

CREATE INDEX idx_notification_history_account_id
    ON notification_history (account_id);

-- Default list ordering (most recent first)
CREATE INDEX idx_notification_history_processed_at
    ON notification_history (processed_at DESC);

-- Ops dashboard: quickly count / list actionable rows
CREATE INDEX idx_notification_history_status
    ON notification_history (status)
    WHERE status IN ('PENDING', 'FAILED');

-- Filter + sort by event type (UI filter bar)
CREATE INDEX idx_notification_history_event_type
    ON notification_history (event_type, processed_at DESC);
