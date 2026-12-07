CREATE TABLE kafka_dlq (
    dlq_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id varchar(128),
    correlation_id varchar(128),
    original_topic varchar(249) NOT NULL,
    original_partition integer NOT NULL,
    original_offset bigint NOT NULL,
    original_key text,
    dlt_topic varchar(249) NOT NULL,
    dlt_partition integer NOT NULL,
    dlt_offset bigint NOT NULL,
    retry_count integer NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    max_retry_count integer NOT NULL CHECK (max_retry_count > 0),
    publish_attempt integer NOT NULL DEFAULT 0 CHECK (publish_attempt >= 0),
    retry_status varchar(16) NOT NULL
        CHECK (retry_status IN ('READY', 'IN_FLIGHT', 'PUBLISHED', 'EXHAUSTED', 'QUARANTINED')),
    next_retry_time timestamptz,
    error_type varchar(256),
    error_message varchar(2048),
    payload bytea NOT NULL,
    payload_hash char(64) NOT NULL,
    headers jsonb NOT NULL,
    lease_owner varchar(128),
    lease_until timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    processed_at timestamptz,
    version bigint NOT NULL DEFAULT 0,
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
