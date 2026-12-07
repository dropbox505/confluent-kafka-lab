-- =============================================================================
-- Complete database schema for confluent-kafka-lab
-- Generated from Flyway migrations V1 – V6
-- Apply in order, or run as a single script on a fresh database.
-- =============================================================================


-- =============================================================================
-- V1 — Core account tables
-- =============================================================================

CREATE TABLE accounts (
    account_id              VARCHAR(36)     PRIMARY KEY,
    account_number          VARCHAR(30)     NOT NULL UNIQUE,
    customer_id             VARCHAR(30)     NOT NULL,
    account_holder_name     VARCHAR(200)    NOT NULL,
    account_type            VARCHAR(20)     NOT NULL,
    status                  VARCHAR(20)     NOT NULL,
    currency                CHAR(3)         NOT NULL,
    balance                 NUMERIC(19, 2)  NOT NULL,
    available_balance       NUMERIC(19, 2)  NOT NULL,
    overdraft_limit         NUMERIC(19, 2)  NOT NULL,
    interest_rate           NUMERIC(5, 2)   NOT NULL,
    branch_code             VARCHAR(20),
    bank_code               VARCHAR(11),
    iban                    VARCHAR(34),
    email                   VARCHAR(254),
    phone_number            VARCHAR(20),
    opened_date             DATE            NOT NULL,
    closed_date             DATE,
    created_at              TIMESTAMPTZ     NOT NULL,
    updated_at              TIMESTAMPTZ     NOT NULL,
    last_transaction_at     TIMESTAMPTZ,
    created_by              VARCHAR(100),
    updated_by              VARCHAR(100),
    deleted                 BOOLEAN         NOT NULL DEFAULT false,
    deleted_at              TIMESTAMPTZ
);

CREATE INDEX idx_accounts_customer_active
    ON accounts (customer_id)
    WHERE deleted = false;
CREATE INDEX idx_accounts_status_active
    ON accounts (status)
    WHERE deleted = false;
CREATE INDEX idx_accounts_type_status_active
    ON accounts (account_type, status)
    WHERE deleted = false;
CREATE INDEX idx_accounts_created_at
    ON accounts (created_at DESC);

CREATE TABLE processed_account_events (
    event_id        UUID            PRIMARY KEY,
    event_type      VARCHAR(40)     NOT NULL,
    account_number  VARCHAR(30)     NOT NULL,
    correlation_id  VARCHAR(128)    NOT NULL,
    occurred_at     TIMESTAMPTZ     NOT NULL,
    processed_at    TIMESTAMPTZ     NOT NULL
);


-- =============================================================================
-- V2 — Kafka dead-letter queue
-- =============================================================================

CREATE TABLE kafka_dlq (
    dlq_id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id            VARCHAR(128),
    correlation_id      VARCHAR(128),
    original_topic      VARCHAR(249)    NOT NULL,
    original_partition  INTEGER         NOT NULL,
    original_offset     BIGINT          NOT NULL,
    original_key        TEXT,
    dlt_topic           VARCHAR(249)    NOT NULL,
    dlt_partition       INTEGER         NOT NULL,
    dlt_offset          BIGINT          NOT NULL,
    retry_count         INTEGER         NOT NULL DEFAULT 0  CHECK (retry_count >= 0),
    max_retry_count     INTEGER         NOT NULL            CHECK (max_retry_count > 0),
    publish_attempt     INTEGER         NOT NULL DEFAULT 0  CHECK (publish_attempt >= 0),
    retry_status        VARCHAR(16)     NOT NULL
        CHECK (retry_status IN ('READY', 'IN_FLIGHT', 'PUBLISHED', 'EXHAUSTED', 'QUARANTINED')),
    next_retry_time     TIMESTAMPTZ,
    error_type          VARCHAR(256),
    error_message       VARCHAR(2048),
    payload             BYTEA           NOT NULL,
    payload_hash        CHAR(64)        NOT NULL,
    headers             JSONB           NOT NULL,
    lease_owner         VARCHAR(128),
    lease_until         TIMESTAMPTZ,
    created_at          TIMESTAMPTZ     NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ     NOT NULL DEFAULT now(),
    processed_at        TIMESTAMPTZ,
    version             BIGINT          NOT NULL DEFAULT 0,

    CONSTRAINT uq_kafka_dlq_dlt_coordinate
        UNIQUE (dlt_topic, dlt_partition, dlt_offset)
);

CREATE INDEX idx_kafka_dlq_due
    ON kafka_dlq (next_retry_time, dlq_id)
    WHERE retry_status = 'READY';
CREATE INDEX idx_kafka_dlq_expired_lease
    ON kafka_dlq (lease_until, dlq_id)
    WHERE retry_status = 'IN_FLIGHT';
CREATE INDEX idx_kafka_dlq_event_id
    ON kafka_dlq (event_id)
    WHERE event_id IS NOT NULL;


-- =============================================================================
-- V3 — Additional monitoring indexes
-- =============================================================================

CREATE INDEX idx_processed_account_events_processed_at
    ON processed_account_events (processed_at);
CREATE INDEX idx_processed_account_events_event_type_processed_at
    ON processed_account_events (event_type, processed_at);
CREATE INDEX idx_kafka_dlq_unpublished_status
    ON kafka_dlq (retry_status)
    WHERE retry_status <> 'PUBLISHED';


-- =============================================================================
-- V4 + V6 — Notification history (EMAIL, SMS, PUSH)
-- =============================================================================

CREATE TABLE notification_history (
    id              UUID            NOT NULL DEFAULT gen_random_uuid(),
    event_id        VARCHAR(36)     NOT NULL,
    correlation_id  VARCHAR(36),
    event_type      VARCHAR(50)     NOT NULL,
    channel         VARCHAR(20)     NOT NULL,
    status          VARCHAR(20)     NOT NULL DEFAULT 'PENDING',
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

CREATE INDEX idx_notification_history_account_number
    ON notification_history (account_number);
CREATE INDEX idx_notification_history_account_id
    ON notification_history (account_id);
CREATE INDEX idx_notification_history_processed_at
    ON notification_history (processed_at DESC);
CREATE INDEX idx_notification_history_status
    ON notification_history (status)
    WHERE status IN ('PENDING', 'FAILED');
CREATE INDEX idx_notification_history_event_type
    ON notification_history (event_type, processed_at DESC);

-- =============================================================================
-- V5 — Audit log
-- =============================================================================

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

