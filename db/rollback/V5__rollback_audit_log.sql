-- =============================================================================
-- Rollback script for V5__create_audit_log
-- Run this to undo V5 before re-applying it (e.g., during development).
-- WARNING: This permanently removes all audit log data.
-- =============================================================================

-- Drop indexes first (implicit on table drop, but explicit for clarity)
DROP INDEX IF EXISTS idx_audit_log_actor_id;
DROP INDEX IF EXISTS idx_audit_log_correlation_id;
DROP INDEX IF EXISTS idx_audit_log_event_type;
DROP INDEX IF EXISTS idx_audit_log_category;
DROP INDEX IF EXISTS idx_audit_log_occurred_at;

-- Drop table (cascades constraints)
DROP TABLE IF EXISTS audit_log;
