CREATE INDEX idx_processed_account_events_processed_at
    ON processed_account_events (processed_at);

CREATE INDEX idx_processed_account_events_event_type_processed_at
    ON processed_account_events (event_type, processed_at);

CREATE INDEX idx_kafka_dlq_unpublished_status
    ON kafka_dlq (retry_status)
    WHERE retry_status <> 'PUBLISHED';
