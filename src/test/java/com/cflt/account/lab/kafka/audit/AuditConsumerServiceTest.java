package com.cflt.account.lab.kafka.audit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.cflt.account.lab.dto.AuditEvent;
import com.cflt.account.lab.enums.AuditEventCategory;
import com.cflt.account.lab.kafka.audit.AuditConsumerService;
import com.cflt.account.lab.repository.AuditLogRepository;

class AuditConsumerServiceTest {

	private final AuditLogRepository auditLogRepository = mock(AuditLogRepository.class);
	private final AuditConsumerService service = new AuditConsumerService(auditLogRepository);

	@Test
	void persistsAuditEventOnFirstSeen() {
		AuditEvent event = new AuditEvent(
				"audit-id-001", "ACCOUNT_MSG_CONSUMED", AuditEventCategory.ACCOUNT,
				"corr-001", "accountNumber=ACCT-001 status=ACTIVE",
				"account-service", Instant.now(), null);
		ConsumerRecord<String, AuditEvent> record =
				new ConsumerRecord<>("audit-topic", 0, 0L, "corr-001", event);
		when(auditLogRepository.insertIfAbsent(
				eq("audit-id-001"), eq("ACCOUNT_MSG_CONSUMED"), eq("ACCOUNT"),
				eq("corr-001"), anyString(), eq("account-service"),
				any(Instant.class), any(Instant.class)))
				.thenReturn(1);

		service.consumeAudit(record);

		verify(auditLogRepository).insertIfAbsent(
				eq("audit-id-001"), eq("ACCOUNT_MSG_CONSUMED"), eq("ACCOUNT"),
				eq("corr-001"), anyString(), eq("account-service"),
				any(Instant.class), any(Instant.class));
	}

	@Test
	void skipsDuplicateAuditEvent() {
		AuditEvent event = new AuditEvent(
				"audit-id-dup", "ACCOUNT_MSG_CONSUMED", AuditEventCategory.ACCOUNT,
				"corr-dup", "summary", "account-service", Instant.now(), null);
		ConsumerRecord<String, AuditEvent> record =
				new ConsumerRecord<>("audit-topic", 0, 1L, "corr-dup", event);
		when(auditLogRepository.insertIfAbsent(
				anyString(), anyString(), anyString(),
				anyString(), anyString(), anyString(),
				any(Instant.class), any(Instant.class)))
				.thenReturn(0);

		service.consumeAudit(record);

		verify(auditLogRepository).insertIfAbsent(
				anyString(), anyString(), anyString(),
				anyString(), anyString(), anyString(),
				any(Instant.class), any(Instant.class));
	}

	@Test
	void handlesNullEventGracefullyWithoutCallingRepository() {
		ConsumerRecord<String, AuditEvent> record =
				new ConsumerRecord<>("audit-topic", 0, 2L, "key", null);

		service.consumeAudit(record);

		verify(auditLogRepository, never()).insertIfAbsent(
				anyString(), anyString(), anyString(),
				anyString(), anyString(), anyString(),
				any(Instant.class), any(Instant.class));
	}

	@Test
	void usesSystemCategoryWhenEventCategoryIsNull() {
		AuditEvent event = new AuditEvent(
				"audit-id-sys", "SOME_INTERNAL_OP", null,
				"corr-sys", "internal operation", "scheduler-service", Instant.now(), null);
		ConsumerRecord<String, AuditEvent> record =
				new ConsumerRecord<>("audit-topic", 0, 3L, "corr-sys", event);
		when(auditLogRepository.insertIfAbsent(
				anyString(), anyString(), anyString(),
				anyString(), anyString(), anyString(),
				any(Instant.class), any(Instant.class)))
				.thenReturn(1);

		service.consumeAudit(record);

		verify(auditLogRepository).insertIfAbsent(
				anyString(), anyString(), eq("SYSTEM"),
				anyString(), anyString(), anyString(),
				any(Instant.class), any(Instant.class));
	}

	@Test
	void persistsNotificationCategoryCorrectly() {
		AuditEvent event = new AuditEvent(
				"audit-notif-001", "NOTIF_SENT", AuditEventCategory.NOTIFICATION,
				"corr-notif", "summary", "notification-service", Instant.now(), null);
		ConsumerRecord<String, AuditEvent> record =
				new ConsumerRecord<>("audit-topic", 0, 5L, "corr-notif", event);
		when(auditLogRepository.insertIfAbsent(anyString(), anyString(), anyString(),
				anyString(), anyString(), anyString(), any(Instant.class), any(Instant.class)))
				.thenReturn(1);

		service.consumeAudit(record);

		verify(auditLogRepository).insertIfAbsent(
				anyString(), anyString(), eq("NOTIFICATION"),
				anyString(), anyString(), anyString(),
				any(Instant.class), any(Instant.class));
	}

	@Test
	void persistsExplicitSystemCategoryCorrectly() {
		AuditEvent event = new AuditEvent(
				"audit-sys-001", "SYSTEM_OP", AuditEventCategory.SYSTEM,
				"corr-sys-explicit", "summary", "scheduler", Instant.now(), null);
		ConsumerRecord<String, AuditEvent> record =
				new ConsumerRecord<>("audit-topic", 0, 6L, "corr-sys-explicit", event);
		when(auditLogRepository.insertIfAbsent(anyString(), anyString(), anyString(),
				anyString(), anyString(), anyString(), any(Instant.class), any(Instant.class)))
				.thenReturn(1);

		service.consumeAudit(record);

		verify(auditLogRepository).insertIfAbsent(
				anyString(), anyString(), eq("SYSTEM"),
				anyString(), anyString(), anyString(),
				any(Instant.class), any(Instant.class));
	}

	@Test
	void usesExactRecordTimestampAsInstantWhenOccurredAtIsNull() {
		long recordTimestamp = 1_700_000_000_000L;
		AuditEvent event = new AuditEvent(
				"audit-ts-exact", "SOME_EVENT", AuditEventCategory.ACCOUNT,
				"corr-ts-exact", "summary", "service", null, null);
		@SuppressWarnings("unchecked")
		ConsumerRecord<String, AuditEvent> record = mock(ConsumerRecord.class);
		when(record.value()).thenReturn(event);
		when(record.partition()).thenReturn(0);
		when(record.offset()).thenReturn(7L);
		when(record.timestamp()).thenReturn(recordTimestamp);
		when(record.headers()).thenReturn(new RecordHeaders());
		when(auditLogRepository.insertIfAbsent(anyString(), anyString(), anyString(),
				anyString(), anyString(), anyString(), any(Instant.class), any(Instant.class)))
				.thenReturn(1);

		service.consumeAudit(record);

		ArgumentCaptor<Instant> occurredAtCaptor = ArgumentCaptor.forClass(Instant.class);
		verify(auditLogRepository).insertIfAbsent(
				anyString(), anyString(), anyString(),
				anyString(), anyString(), anyString(),
				occurredAtCaptor.capture(), any(Instant.class));
		assertThat(occurredAtCaptor.getValue()).isEqualTo(Instant.ofEpochMilli(recordTimestamp));
	}

	@Test
	void fallsBackToRecordTimestampWhenEventOccurredAtIsNull() {
		AuditEvent event = new AuditEvent(
				"audit-id-ts", "ACCOUNT_MSG_CONSUMED", AuditEventCategory.ACCOUNT,
				"corr-ts", "summary", "account-service", null, null);
		ConsumerRecord<String, AuditEvent> record =
				new ConsumerRecord<>("audit-topic", 0, 4L, "corr-ts", event);
		when(auditLogRepository.insertIfAbsent(
				anyString(), anyString(), anyString(),
				anyString(), anyString(), anyString(),
				any(Instant.class), any(Instant.class)))
				.thenReturn(1);

		service.consumeAudit(record);

		verify(auditLogRepository).insertIfAbsent(
				anyString(), anyString(), anyString(),
				anyString(), anyString(), anyString(),
				any(Instant.class), any(Instant.class));
	}
}
