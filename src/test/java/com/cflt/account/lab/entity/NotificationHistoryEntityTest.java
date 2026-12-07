package com.cflt.account.lab.entity;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import com.cflt.account.lab.enums.NotificationChannel;
import com.cflt.account.lab.enums.NotificationEventType;
import com.cflt.account.lab.enums.NotificationStatus;

class NotificationHistoryEntityTest {

    private static final Instant OCCURRED  = Instant.parse("2026-01-01T10:00:00Z");
    private static final Instant PROCESSED = Instant.parse("2026-01-01T10:00:01Z");

    // ── Builder / all fields ─────────────────────────────────────────────

    @Test
    void builderPopulatesAllFields() {
        UUID id = UUID.randomUUID();
        NotificationHistoryEntity e = NotificationHistoryEntity.builder()
                .id(id)
                .eventId("evt-001")
                .eventType(NotificationEventType.ACCOUNT_ACTIVE)
                .accountId("acct-001")
                .accountNumber("ACCT-000000001")
                .customerId("CUST-10000001")
                .recipientEmail("alice@example.com")
                .recipientName("Alice")
                .recipientPhone("+1-555-0001")
                .channel(NotificationChannel.EMAIL)
                .status(NotificationStatus.SENT)
                .errorMessage(null)
                .correlationId("corr-001")
                .occurredAt(OCCURRED)
                .processedAt(PROCESSED)
                .build();

        assertThat(e.getId()).isEqualTo(id);
        assertThat(e.getEventId()).isEqualTo("evt-001");
        assertThat(e.getEventType()).isEqualTo(NotificationEventType.ACCOUNT_ACTIVE);
        assertThat(e.getAccountId()).isEqualTo("acct-001");
        assertThat(e.getAccountNumber()).isEqualTo("ACCT-000000001");
        assertThat(e.getCustomerId()).isEqualTo("CUST-10000001");
        assertThat(e.getRecipientEmail()).isEqualTo("alice@example.com");
        assertThat(e.getRecipientName()).isEqualTo("Alice");
        assertThat(e.getRecipientPhone()).isEqualTo("+1-555-0001");
        assertThat(e.getChannel()).isEqualTo(NotificationChannel.EMAIL);
        assertThat(e.getStatus()).isEqualTo(NotificationStatus.SENT);
        assertThat(e.getErrorMessage()).isNull();
        assertThat(e.getCorrelationId()).isEqualTo("corr-001");
        assertThat(e.getOccurredAt()).isEqualTo(OCCURRED);
        assertThat(e.getProcessedAt()).isEqualTo(PROCESSED);
    }

    // ── No-args constructor + setters ─────────────────────────────────────

    @Test
    void noArgsConstructorAndSettersWorkCorrectly() {
        NotificationHistoryEntity e = new NotificationHistoryEntity();
        e.setEventId("evt-002");
        e.setEventType(NotificationEventType.ACCOUNT_PENDING);
        e.setStatus(NotificationStatus.PENDING);
        e.setChannel(NotificationChannel.SMS);

        assertThat(e.getEventId()).isEqualTo("evt-002");
        assertThat(e.getStatus()).isEqualTo(NotificationStatus.PENDING);
        assertThat(e.getChannel()).isEqualTo(NotificationChannel.SMS);
        assertThat(e.getRecipientEmail()).isNull();
        assertThat(e.getErrorMessage()).isNull();
    }

    // ── Optional fields accept null ───────────────────────────────────────

    @Test
    void optionalFieldsAcceptNull() {
        NotificationHistoryEntity e = baseEntity("evt-003", NotificationChannel.PUSH).toBuilder()
                .recipientEmail(null)
                .recipientName(null)
                .recipientPhone(null)
                .errorMessage(null)
                .correlationId(null)
                .build();

        assertThat(e.getRecipientEmail()).isNull();
        assertThat(e.getRecipientName()).isNull();
        assertThat(e.getRecipientPhone()).isNull();
        assertThat(e.getErrorMessage()).isNull();
        assertThat(e.getCorrelationId()).isNull();
    }

    // ── All channel variants ──────────────────────────────────────────────

    @Test
    void supportsAllNotificationChannels() {
        for (NotificationChannel ch : NotificationChannel.values()) {
            NotificationHistoryEntity e = baseEntity("evt-ch-" + ch.name(), ch);
            assertThat(e.getChannel()).isEqualTo(ch);
        }
    }

    // ── All status variants ───────────────────────────────────────────────

    @Test
    void supportsAllNotificationStatuses() {
        for (NotificationStatus status : NotificationStatus.values()) {
            NotificationHistoryEntity e = baseEntity("evt-st-" + status.name(), NotificationChannel.EMAIL)
                    .toBuilder().status(status).build();
            assertThat(e.getStatus()).isEqualTo(status);
        }
    }

    // ── All event type variants ───────────────────────────────────────────

    @Test
    void supportsAllNotificationEventTypes() {
        for (NotificationEventType type : NotificationEventType.values()) {
            NotificationHistoryEntity e = baseEntity("evt-et-" + type.name(), NotificationChannel.EMAIL)
                    .toBuilder().eventType(type).build();
            assertThat(e.getEventType()).isEqualTo(type);
        }
    }

    // ── FAILED status carries errorMessage ───────────────────────────────

    @Test
    void failedStatusCanCarryErrorMessage() {
        NotificationHistoryEntity e = baseEntity("evt-fail", NotificationChannel.EMAIL).toBuilder()
                .status(NotificationStatus.FAILED)
                .errorMessage("SMTP connection refused")
                .build();

        assertThat(e.getStatus()).isEqualTo(NotificationStatus.FAILED);
        assertThat(e.getErrorMessage()).isEqualTo("SMTP connection refused");
    }

    // ── SMS entity uses recipientPhone, not email ─────────────────────────

    @Test
    void smsEntityUsesPhoneAndNotEmail() {
        NotificationHistoryEntity e = baseEntity("evt-sms", NotificationChannel.SMS).toBuilder()
                .recipientEmail(null)
                .recipientPhone("+49-30-12345678")
                .build();

        assertThat(e.getChannel()).isEqualTo(NotificationChannel.SMS);
        assertThat(e.getRecipientPhone()).isEqualTo("+49-30-12345678");
        assertThat(e.getRecipientEmail()).isNull();
    }

    // ── PUSH entity carries only name ─────────────────────────────────────

    @Test
    void pushEntityRequiresNeitherEmailNorPhone() {
        NotificationHistoryEntity e = baseEntity("evt-push", NotificationChannel.PUSH).toBuilder()
                .recipientEmail(null)
                .recipientPhone(null)
                .recipientName("Bob")
                .build();

        assertThat(e.getChannel()).isEqualTo(NotificationChannel.PUSH);
        assertThat(e.getRecipientEmail()).isNull();
        assertThat(e.getRecipientPhone()).isNull();
        assertThat(e.getRecipientName()).isEqualTo("Bob");
    }

    // ── equals / hashCode (Lombok @Data — all fields) ────────────────────

    @Test
    void equalityReflectsAllFields() {
        UUID id = UUID.randomUUID();
        NotificationHistoryEntity a = baseEntity("evt-eq", NotificationChannel.EMAIL).toBuilder().id(id).build();
        NotificationHistoryEntity b = baseEntity("evt-eq", NotificationChannel.EMAIL).toBuilder().id(id).build();
        NotificationHistoryEntity diffId = baseEntity("evt-DIFF", NotificationChannel.EMAIL).toBuilder().id(id).build();

        assertThat(a).isEqualTo(b);
        assertThat(a).isNotEqualTo(diffId);
        assertThat(a).isNotEqualTo(null);
        assertThat(a.hashCode()).isEqualTo(b.hashCode());
    }

    // ── toString does not throw ───────────────────────────────────────────

    @Test
    void toStringDoesNotThrowAndContainsEventId() {
        NotificationHistoryEntity e = baseEntity("evt-str", NotificationChannel.EMAIL);
        assertThat(e.toString()).contains("evt-str");
    }

    // ── Setter mutability ─────────────────────────────────────────────────

    @Test
    void statusCanBeUpdatedAfterCreation() {
        NotificationHistoryEntity e = baseEntity("evt-mut", NotificationChannel.EMAIL);
        e.setStatus(NotificationStatus.SENT);
        e.setProcessedAt(PROCESSED.plusSeconds(5));
        assertThat(e.getStatus()).isEqualTo(NotificationStatus.SENT);
        assertThat(e.getProcessedAt()).isAfter(PROCESSED);
    }

    // ── Helper ────────────────────────────────────────────────────────────

    private static NotificationHistoryEntity baseEntity(String eventId, NotificationChannel channel) {
        return NotificationHistoryEntity.builder()
                .eventId(eventId)
                .eventType(NotificationEventType.ACCOUNT_ACTIVE)
                .accountId("acct-001")
                .accountNumber("ACCT-000000001")
                .customerId("CUST-10000001")
                .recipientEmail("alice@example.com")
                .recipientName("Alice")
                .recipientPhone("+1-555-0001")
                .channel(channel)
                .status(NotificationStatus.PENDING)
                .correlationId("corr-001")
                .occurredAt(OCCURRED)
                .processedAt(PROCESSED)
                .build();
    }
}
