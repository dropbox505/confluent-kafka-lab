-- =============================================================================
-- Rollback script for V4__create_notification_tables
-- Run this to undo V4 before re-applying it (e.g., during development).
-- WARNING: This permanently removes all notification history data.
-- =============================================================================

-- Drop indexes first (implicit on table drop, but explicit for clarity)
DROP INDEX IF EXISTS idx_notification_history_event_type;
DROP INDEX IF EXISTS idx_notification_history_status;
DROP INDEX IF EXISTS idx_notification_history_processed_at;
DROP INDEX IF EXISTS idx_notification_history_account_id;
DROP INDEX IF EXISTS idx_notification_history_account_number;

-- Drop table (cascades constraints)
DROP TABLE IF EXISTS notification_history;
