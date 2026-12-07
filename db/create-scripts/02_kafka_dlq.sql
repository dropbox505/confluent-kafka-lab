-- =============================================================================
-- Table: kafka_dlq
-- Purpose : Dead-letter queue store for messages that failed processing on
--           accounts-topic.  The retry relay picks up READY rows, sets the
--           lease (IN_FLIGHT), republishes to the original topic, and marks
--           them PUBLISHED.  After max_retry_count failures the row becomes
--           EXHAUSTED / QUARANTINED and requires manual intervention.
--
-- Status values : READY | IN_FLIGHT | PUBLISHED | EXHAUSTED | QUARANTINED
-- =============================================================================

-- ── Drop (safe re-create) ────────────────────────────────────────────────────
DROP TABLE IF EXISTS kafka_dlq;

-- ── kafka_dlq ─────────────────────────────────────────────────────────────────
CREATE TABLE kafka_dlq (
    dlq_id              BIGINT GENERATED ALWAYS AS IDENTITY,
    event_id            VARCHAR(128),
    correlation_id      VARCHAR(128),
    original_topic      VARCHAR(249)    NOT NULL,
    original_partition  INTEGER         NOT NULL,
    original_offset     BIGINT          NOT NULL,
    original_key        TEXT,
    dlt_topic           VARCHAR(249)    NOT NULL,
    dlt_partition       INTEGER         NOT NULL,
    dlt_offset          BIGINT          NOT NULL,
    retry_count         INTEGER         NOT NULL    DEFAULT 0,
    max_retry_count     INTEGER         NOT NULL,
    publish_attempt     INTEGER         NOT NULL    DEFAULT 0,
    retry_status        VARCHAR(16)     NOT NULL    DEFAULT 'READY',
    next_retry_time     TIMESTAMPTZ,
    error_type          VARCHAR(256),
    error_message       VARCHAR(2048),
    payload             BYTEA           NOT NULL,
    payload_hash        CHAR(64)        NOT NULL,
    headers             JSONB           NOT NULL,
    lease_owner         VARCHAR(128),
    lease_until         TIMESTAMPTZ,
    created_at          TIMESTAMPTZ     NOT NULL    DEFAULT now(),
    updated_at          TIMESTAMPTZ     NOT NULL    DEFAULT now(),
    processed_at        TIMESTAMPTZ,
    version             BIGINT          NOT NULL    DEFAULT 0,

    CONSTRAINT pk_kafka_dlq
        PRIMARY KEY (dlq_id),
    CONSTRAINT uq_kafka_dlq_dlt_coordinate
        UNIQUE (dlt_topic, dlt_partition, dlt_offset),
    CONSTRAINT chk_kafka_dlq_retry_status
        CHECK (retry_status IN ('READY', 'IN_FLIGHT', 'PUBLISHED', 'EXHAUSTED', 'QUARANTINED')),
    CONSTRAINT chk_kafka_dlq_retry_count
        CHECK (retry_count >= 0),
    CONSTRAINT chk_kafka_dlq_max_retry_count
        CHECK (max_retry_count > 0),
    CONSTRAINT chk_kafka_dlq_publish_attempt
        CHECK (publish_attempt >= 0)
);

-- Retry relay: fetch next due READY rows
CREATE INDEX idx_kafka_dlq_due
    ON kafka_dlq (next_retry_time, dlq_id)
    WHERE retry_status = 'READY';

-- Lease expiry sweep (reclaim stale IN_FLIGHT rows)
CREATE INDEX idx_kafka_dlq_expired_lease
    ON kafka_dlq (lease_until, dlq_id)
    WHERE retry_status = 'IN_FLIGHT';

-- Lookup by upstream event ID
CREATE INDEX idx_kafka_dlq_event_id
    ON kafka_dlq (event_id)
    WHERE event_id IS NOT NULL;

-- Monitoring dashboard: all unresolved rows (excludes PUBLISHED only)
CREATE INDEX idx_kafka_dlq_unpublished_status
    ON kafka_dlq (retry_status)
    WHERE retry_status <> 'PUBLISHED';
