-- =============================================================================
-- Sample audit_log rows — development / demo use only
-- =============================================================================
-- Covers all three categories (ACCOUNT, NOTIFICATION, SYSTEM) so the audit
-- log UI pages show realistic data immediately after applying V5.
-- =============================================================================

INSERT INTO audit_log (audit_id, event_type, category, correlation_id, summary, actor_id, occurred_at, persisted_at)
VALUES

-- ACCOUNT category
('aud-00000001-0000-0000-0000-000000000001',
 'ACCOUNT_MSG_CONSUMED', 'ACCOUNT',
 'corr-00000001-0000-0000-0000-000000000001',
 'accountNumber=ACCT-000000001 customerId=CUST-10000001 status=ACTIVE correlationId=corr-00000001',
 'account-service',
 now() - interval '3 hours', now() - interval '3 hours'),

('aud-00000002-0000-0000-0000-000000000002',
 'ACCOUNT_MSG_CONSUMED', 'ACCOUNT',
 'corr-00000002-0000-0000-0000-000000000002',
 'accountNumber=ACCT-000000002 customerId=CUST-10000002 status=FROZEN correlationId=corr-00000002',
 'account-service',
 now() - interval '2 hours 30 minutes', now() - interval '2 hours 30 minutes'),

('aud-00000003-0000-0000-0000-000000000003',
 'ACCOUNT_MSG_CONSUMED', 'ACCOUNT',
 'corr-00000003-0000-0000-0000-000000000003',
 'accountNumber=ACCT-000000003 customerId=CUST-10000003 status=CLOSED correlationId=corr-00000003',
 'account-service',
 now() - interval '2 hours', now() - interval '2 hours'),

-- NOTIFICATION category
('aud-00000004-0000-0000-0000-000000000004',
 'NOTIFICATION_ACCOUNT_ACTIVE', 'NOTIFICATION',
 'corr-00000001-0000-0000-0000-000000000001',
 'eventId=evt-00000001 accountNumber=ACCT-000000001 channel=EMAIL status=SENT',
 'account-service',
 now() - interval '3 hours', now() - interval '3 hours'),

('aud-00000005-0000-0000-0000-000000000005',
 'NOTIFICATION_ACCOUNT_FROZEN', 'NOTIFICATION',
 'corr-00000002-0000-0000-0000-000000000002',
 'eventId=evt-00000002 accountNumber=ACCT-000000002 channel=EMAIL status=FAILED errorMessage=Connection refused',
 'account-service',
 now() - interval '2 hours 30 minutes', now() - interval '2 hours 30 minutes'),

('aud-00000006-0000-0000-0000-000000000006',
 'NOTIFICATION_ACCOUNT_CLOSED', 'NOTIFICATION',
 'corr-00000003-0000-0000-0000-000000000003',
 'eventId=evt-00000003 accountNumber=ACCT-000000003 channel=EMAIL status=SENT',
 'account-service',
 now() - interval '2 hours', now() - interval '2 hours'),

-- SYSTEM category
('aud-00000007-0000-0000-0000-000000000007',
 'DLQ_RECORD_QUARANTINED', 'SYSTEM',
 NULL,
 'dlqId=42 originalTopic=accounts-topic retryCount=5 errorType=DeserializationException',
 'account-service',
 now() - interval '90 minutes', now() - interval '90 minutes'),

('aud-00000008-0000-0000-0000-000000000008',
 'RETRY_RELAY_PUBLISHED', 'SYSTEM',
 'corr-00000004-0000-0000-0000-000000000004',
 'dlqId=38 originalTopic=accounts-topic publishAttempt=3 nextStatus=PUBLISHED',
 'account-service',
 now() - interval '45 minutes', now() - interval '45 minutes');
