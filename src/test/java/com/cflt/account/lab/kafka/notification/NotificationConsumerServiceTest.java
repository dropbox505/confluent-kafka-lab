package com.cflt.account.lab.kafka.notification;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import com.cflt.account.lab.dto.NotificationEvent;
import com.cflt.account.lab.enums.NotificationChannel;
import com.cflt.account.lab.enums.NotificationEventType;
import com.cflt.account.lab.enums.NotificationStatus;
import com.cflt.account.lab.kafka.audit.AuditService;
import com.cflt.account.lab.kafka.notification.EmailNotificationService;
import com.cflt.account.lab.kafka.notification.NotificationConsumerService;
import com.cflt.account.lab.kafka.notification.PushNotificationService;
import com.cflt.account.lab.kafka.notification.SmsNotificationService;
import com.cflt.account.lab.repository.NotificationHistoryRepository;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;

class NotificationConsumerServiceTest {

    private final Validator validator = mock(Validator.class);
    private final NotificationHistoryRepository repository = mock(NotificationHistoryRepository.class);
    private final EmailNotificationService emailService = mock(EmailNotificationService.class);
    private final SmsNotificationService smsService = mock(SmsNotificationService.class);
    private final PushNotificationService pushService = mock(PushNotificationService.class);
    private final AuditService auditService = mock(AuditService.class);

    private NotificationConsumerService service;

    @BeforeEach
    void setUp() {
        service = new NotificationConsumerService(
                validator, repository, emailService, smsService, pushService, auditService);
        TransactionSynchronizationManager.initSynchronization();
    }

    @AfterEach
    void clearTx() {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.clearSynchronization();
        }
    }

    // ── Happy path: EMAIL dispatched and audit deferred ───────────────────

    @Test
    void dispatchesEmailAndRegistersAuditSyncOnFirstSeen() {
        NotificationEvent event = emailEvent("evt-001", "corr-001");
        when(validator.validate(event)).thenReturn(Set.of());
        stubInsert(1);
        when(emailService.send(event)).thenReturn(NotificationStatus.SENT);

        service.consumeNotification(record(event));

        verify(emailService).send(event);
        verify(repository).updateStatus(eq("evt-001"), eq(NotificationStatus.SENT), eq(null), any());

        // afterCommit fires audit
        TransactionSynchronizationManager.getSynchronizations()
                .forEach(TransactionSynchronization::afterCommit);
        verify(auditService).recordAudit(
                eq("NOTIFICATION_ACCOUNT_ACTIVE"), anyString(), eq("evt-001"));
    }

    // ── Deduplication: insertIfAbsent returns 0 → skip everything ────────

    @Test
    void skipsDispatchAndAuditForDuplicateEventId() {
        NotificationEvent event = emailEvent("evt-dup", "corr-dup");
        when(validator.validate(event)).thenReturn(Set.of());
        stubInsert(0);

        service.consumeNotification(record(event));

        verify(emailService, never()).send(any());
        verify(smsService, never()).send(any());
        verify(pushService, never()).send(any());
        verify(repository, never()).updateStatus(any(), any(), any(), any());
        verify(auditService, never()).recordAudit(any(), any(), any());
    }

    // ── SMS dispatch ──────────────────────────────────────────────────────

    @Test
    void dispatchesSmsChannel() {
        NotificationEvent event = channelEvent("evt-sms", "corr-sms", NotificationChannel.SMS, "+1-555-0001");
        when(validator.validate(event)).thenReturn(Set.of());
        stubInsert(1);
        when(smsService.send(event)).thenReturn(NotificationStatus.SENT);

        service.consumeNotification(record(event));

        verify(smsService).send(event);
        verify(emailService, never()).send(any());
        verify(repository).updateStatus(eq("evt-sms"), eq(NotificationStatus.SENT), eq(null), any());
    }

    // ── PUSH dispatch ─────────────────────────────────────────────────────

    @Test
    void dispatchesPushChannel() {
        NotificationEvent event = channelEvent("evt-push", "corr-push", NotificationChannel.PUSH, null);
        when(validator.validate(event)).thenReturn(Set.of());
        stubInsert(1);
        when(pushService.send(event)).thenReturn(NotificationStatus.SENT);

        service.consumeNotification(record(event));

        verify(pushService).send(event);
        verify(emailService, never()).send(any());
    }

    // ── EMAIL skipped when no address ────────────────────────────────────

    @Test
    void skipsEmailWhenRecipientEmailIsNull() {
        NotificationEvent event = new NotificationEvent(
                "evt-noemail", "corr-noemail", NotificationEventType.ACCOUNT_ACTIVE,
                "acct-id", "ACCT-001", "CUST-001",
                null, "Alice", null,
                NotificationChannel.EMAIL, Instant.now(), Map.of());
        when(validator.validate(event)).thenReturn(Set.of());
        stubInsert(1);

        service.consumeNotification(record(event));

        verify(emailService, never()).send(any());
        verify(repository).updateStatus(eq("evt-noemail"), eq(NotificationStatus.SKIPPED), eq(null), any());
    }

    // ── Dispatch failure persisted as FAILED ─────────────────────────────

    @Test
    void recordsFailedStatusWhenDispatchThrows() {
        NotificationEvent event = emailEvent("evt-fail", "corr-fail");
        when(validator.validate(event)).thenReturn(Set.of());
        stubInsert(1);
        when(emailService.send(event)).thenThrow(new RuntimeException("SMTP down"));

        service.consumeNotification(record(event));

        verify(repository).updateStatus(
                eq("evt-fail"), eq(NotificationStatus.FAILED), eq("SMTP down"), any());
    }

    // ── Null payload ─────────────────────────────────────────────────────

    @Test
    void handlesNullPayloadWithoutCallingRepository() {
        ConsumerRecord<String, NotificationEvent> nullRecord =
                new ConsumerRecord<>("notification-topic", 0, 1L, "key", null);

        service.consumeNotification(nullRecord);

        verify(repository, never()).insertIfAbsent(any(), any(), any(), any(),
                any(), any(), any(), any(), any(), any(), any(), any());
    }

    // ── Validation failure ────────────────────────────────────────────────

    @Test
    void throwsConstraintViolationExceptionOnInvalidEvent() {
        NotificationEvent event = emailEvent("evt-bad", "corr-bad");
        @SuppressWarnings("unchecked")
        ConstraintViolation<NotificationEvent> violation = mock(ConstraintViolation.class);
        when(validator.validate(event)).thenReturn(Set.of(violation));

        assertThatThrownBy(() -> service.consumeNotification(record(event)))
                .isInstanceOf(ConstraintViolationException.class);

        verify(repository, never()).insertIfAbsent(any(), any(), any(), any(),
                any(), any(), any(), any(), any(), any(), any(), any());
    }

    // ── Helpers ───────────────────────────────────────────────────────────

    private void stubInsert(int result) {
        when(repository.insertIfAbsent(
                anyString(), anyString(), anyString(), anyString(),
                anyString(), any(), any(), any(),
                anyString(), any(),
                any(Instant.class), any(Instant.class)))
                .thenReturn(result);
    }

    private static NotificationEvent emailEvent(String eventId, String correlationId) {
        return new NotificationEvent(
                eventId, correlationId, NotificationEventType.ACCOUNT_ACTIVE,
                "acct-id-001", "ACCT-000000001", "CUST-10000001",
                "alice@example.com", "Alice", null,
                NotificationChannel.EMAIL, Instant.now(), Map.of());
    }

    private static NotificationEvent channelEvent(
            String eventId, String correlationId, NotificationChannel channel, String phone) {
        return new NotificationEvent(
                eventId, correlationId, NotificationEventType.ACCOUNT_ACTIVE,
                "acct-id-001", "ACCT-000000001", "CUST-10000001",
                null, "Alice", phone,
                channel, Instant.now(), Map.of());
    }

    private static ConsumerRecord<String, NotificationEvent> record(NotificationEvent event) {
        return new ConsumerRecord<>("notification-topic", 0, 0L, event.correlationId(), event);
    }
}
