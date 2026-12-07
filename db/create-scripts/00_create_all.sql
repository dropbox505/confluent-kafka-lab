-- =============================================================================
-- Master create script — confluent-kafka-lab
-- Runs all four domain scripts in dependency order on a fresh (empty) database.
--
-- Usage (psql):
--   psql -h <host> -U <user> -d <dbname> -f 00_create_all.sql
--
-- Usage (individual scripts):
--   psql ... -f 01_accounts.sql
--   psql ... -f 02_kafka_dlq.sql
--   psql ... -f 03_notification_history.sql
--   psql ... -f 04_audit_log.sql
--
-- Idempotent: each script drops its tables before re-creating them.
-- WARNING: running this on a live database will DELETE ALL DATA.
-- =============================================================================

\echo '── 01 · accounts + processed_account_events ─────────────────────────'
\ir 01_accounts.sql

\echo '── 02 · kafka_dlq ───────────────────────────────────────────────────'
\ir 02_kafka_dlq.sql

\echo '── 03 · notification_history ────────────────────────────────────────'
\ir 03_notification_history.sql

\echo '── 04 · audit_log ───────────────────────────────────────────────────'
\ir 04_audit_log.sql

\echo '── Done. All tables and indexes created. ────────────────────────────'
