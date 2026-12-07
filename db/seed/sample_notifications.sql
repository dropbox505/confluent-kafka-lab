-- =============================================================================
-- Sample notification_history rows — development / demo use only
-- =============================================================================
-- Covers every status (SENT, FAILED, SKIPPED, PENDING) and all six event types
-- so the notification history UI pages show realistic data immediately.
-- =============================================================================

INSERT INTO notification_history (
    id, event_id, correlation_id, event_type, channel, status,
    account_id, account_number, customer_id,
    recipient_email, recipient_name,
    error_message, occurred_at, processed_at
) VALUES

-- ACCOUNT_ACTIVE → SENT
(gen_random_uuid(),
 'evt-00000001-0000-0000-0000-000000000001',
 'corr-00000001-0000-0000-0000-000000000001',
 'ACCOUNT_ACTIVE', 'EMAIL', 'SENT',
 'acct-id-001', 'ACCT-000000001', 'CUST-10000001',
 'alice.johnson@example.com', 'Alice Johnson',
 NULL,
 now() - interval '2 hours', now() - interval '2 hours'),

-- ACCOUNT_PENDING → SENT
(gen_random_uuid(),
 'evt-00000002-0000-0000-0000-000000000002',
 'corr-00000002-0000-0000-0000-000000000002',
 'ACCOUNT_PENDING', 'EMAIL', 'SENT',
 'acct-id-002', 'ACCT-000000002', 'CUST-10000002',
 'bob.smith@example.com', 'Bob Smith',
 NULL,
 now() - interval '90 minutes', now() - interval '90 minutes'),

-- ACCOUNT_FROZEN → FAILED (no SMTP configured)
(gen_random_uuid(),
 'evt-00000003-0000-0000-0000-000000000003',
 'corr-00000003-0000-0000-0000-000000000003',
 'ACCOUNT_FROZEN', 'EMAIL', 'FAILED',
 'acct-id-003', 'ACCT-000000003', 'CUST-10000003',
 'carol.davis@example.com', 'Carol Davis',
 'Connection refused: mail.example.com:587',
 now() - interval '75 minutes', now() - interval '75 minutes'),

-- ACCOUNT_SUSPENDED → SENT
(gen_random_uuid(),
 'evt-00000004-0000-0000-0000-000000000004',
 'corr-00000004-0000-0000-0000-000000000004',
 'ACCOUNT_SUSPENDED', 'EMAIL', 'SENT',
 'acct-id-004', 'ACCT-000000004', 'CUST-10000004',
 'david.wilson@example.com', 'David Wilson',
 NULL,
 now() - interval '60 minutes', now() - interval '60 minutes'),

-- ACCOUNT_DORMANT → SKIPPED (no email on account)
(gen_random_uuid(),
 'evt-00000005-0000-0000-0000-000000000005',
 'corr-00000005-0000-0000-0000-000000000005',
 'ACCOUNT_DORMANT', 'EMAIL', 'SKIPPED',
 'acct-id-005', 'ACCT-000000005', 'CUST-10000005',
 NULL, 'Eve Martinez',
 NULL,
 now() - interval '45 minutes', now() - interval '45 minutes'),

-- ACCOUNT_CLOSED → SENT
(gen_random_uuid(),
 'evt-00000006-0000-0000-0000-000000000006',
 'corr-00000006-0000-0000-0000-000000000006',
 'ACCOUNT_CLOSED', 'EMAIL', 'SENT',
 'acct-id-006', 'ACCT-000000006', 'CUST-10000006',
 'frank.brown@example.com', 'Frank Brown',
 NULL,
 now() - interval '30 minutes', now() - interval '30 minutes'),

-- ACCOUNT_ACTIVE → PENDING (in-flight, not yet dispatched)
(gen_random_uuid(),
 'evt-00000007-0000-0000-0000-000000000007',
 'corr-00000007-0000-0000-0000-000000000007',
 'ACCOUNT_ACTIVE', 'EMAIL', 'PENDING',
 'acct-id-007', 'ACCT-000000007', 'CUST-10000007',
 'grace.lee@example.com', 'Grace Lee',
 NULL,
 now() - interval '5 minutes', now() - interval '5 minutes'),

-- ACCOUNT_ACTIVE → FAILED (bad email address)
(gen_random_uuid(),
 'evt-00000008-0000-0000-0000-000000000008',
 'corr-00000008-0000-0000-0000-000000000008',
 'ACCOUNT_ACTIVE', 'EMAIL', 'FAILED',
 'acct-id-008', 'ACCT-000000008', 'CUST-10000008',
 'not-a-valid-email', 'Henry Taylor',
 'Invalid email address format: not-a-valid-email',
 now() - interval '2 minutes', now() - interval '2 minutes');
