-- =============================================================================
-- Rollback script for V6__extend_notification_channels
-- WARNING: This removes recipient_phone data and reverts channel constraint to EMAIL only.
-- =============================================================================

ALTER TABLE notification_history
    DROP CONSTRAINT IF EXISTS chk_notification_history_channel;

ALTER TABLE notification_history
    ADD CONSTRAINT chk_notification_history_channel
    CHECK (channel IN ('EMAIL'));

ALTER TABLE notification_history
    DROP COLUMN IF EXISTS recipient_phone;
