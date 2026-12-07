package com.cflt.account.lab.kafka.audit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import com.cflt.account.lab.dto.AuditEvent;
import com.cflt.account.lab.enums.AuditEventCategory;
import com.cflt.account.lab.kafka.KafkaTopicProperties;
import com.cflt.account.lab.kafka.audit.AuditService;

class AuditServiceTest {

	@SuppressWarnings("unchecked")
	private final KafkaTemplate<String, AuditEvent> template = mock(KafkaTemplate.class);

	@Test
	void publishesAuditEventToConfiguredTopicWithAllFields() {
		KafkaTopicProperties topics = new KafkaTopicProperties();
		RecordMetadata metadata = mock(RecordMetadata.class);
		when(metadata.partition()).thenReturn(1);
		when(metadata.offset()).thenReturn(20L);
		@SuppressWarnings("unchecked")
		SendResult<String, AuditEvent> result = mock(SendResult.class);
		when(result.getRecordMetadata()).thenReturn(metadata);
		when(template.send(anyString(), anyString(), any(AuditEvent.class)))
				.thenReturn(CompletableFuture.completedFuture(result));

		new AuditService(template, topics, "test-service")
				.recordAudit("ACCOUNT_CREATED", "accountId=123", "corr-1");

		var captor = ArgumentCaptor.forClass(AuditEvent.class);
		verify(template).send(eq(topics.getAudit()), eq("corr-1"), captor.capture());

		AuditEvent audit = captor.getValue();
		assertThat(audit.eventType()).isEqualTo("ACCOUNT_CREATED");
		assertThat(audit.correlationId()).isEqualTo("corr-1");
		assertThat(audit.summary()).isEqualTo("accountId=123");
		assertThat(audit.category()).isEqualTo(AuditEventCategory.ACCOUNT);
		assertThat(audit.actorId()).isEqualTo("test-service");
		assertThat(audit.occurredAt()).isNotNull();
		// Deterministic: same eventType + correlationId → same auditId every time.
		String expectedAuditId = UUID.nameUUIDFromBytes(
				"ACCOUNT_CREATED:corr-1".getBytes(StandardCharsets.UTF_8)).toString();
		assertThat(audit.auditId()).isEqualTo(expectedAuditId);
	}

	@Test
	void producesSameAuditIdForIdenticalInputsSoConsumerCanDeduplicate() {
		KafkaTopicProperties topics = new KafkaTopicProperties();
		when(template.send(anyString(), anyString(), any(AuditEvent.class)))
				.thenReturn(CompletableFuture.completedFuture(null));
		AuditService service = new AuditService(template, topics, "test-service");

		service.recordAudit("ACCOUNT_MSG_CONSUMED", "summary-1", "corr-dup");
		service.recordAudit("ACCOUNT_MSG_CONSUMED", "summary-2", "corr-dup");

		var captor = ArgumentCaptor.forClass(AuditEvent.class);
		verify(template, org.mockito.Mockito.times(2))
				.send(anyString(), anyString(), captor.capture());
		var ids = captor.getAllValues().stream().map(AuditEvent::auditId).toList();
		assertThat(ids.get(0)).isEqualTo(ids.get(1));
	}

	@Test
	void classifiesNotificationEventTypeAsNotificationCategory() {
		KafkaTopicProperties topics = new KafkaTopicProperties();
		when(template.send(anyString(), anyString(), any(AuditEvent.class)))
				.thenReturn(CompletableFuture.completedFuture(null));

		new AuditService(template, topics, "test-service")
				.recordAudit("NOTIFICATION_ACCOUNT_ACTIVE", "notificationId=abc", "corr-2");

		var captor = ArgumentCaptor.forClass(AuditEvent.class);
		verify(template).send(anyString(), eq("corr-2"), captor.capture());
		assertThat(captor.getValue().category()).isEqualTo(AuditEventCategory.NOTIFICATION);
	}

	@Test
	void classifiesUnknownEventTypeAsSystemCategory() {
		KafkaTopicProperties topics = new KafkaTopicProperties();
		when(template.send(anyString(), anyString(), any(AuditEvent.class)))
				.thenReturn(CompletableFuture.completedFuture(null));

		new AuditService(template, topics, "test-service")
				.recordAudit("SYSTEM_STARTUP", "startup complete", "corr-3");

		var captor = ArgumentCaptor.forClass(AuditEvent.class);
		verify(template).send(anyString(), eq("corr-3"), captor.capture());
		assertThat(captor.getValue().category()).isEqualTo(AuditEventCategory.SYSTEM);
	}

	@Test
	void swallowsKafkaSendExceptionWithoutBlockingCaller() {
		doThrow(new KafkaException("broker unavailable"))
				.when(template).send(anyString(), anyString(), any(AuditEvent.class));
		new AuditService(template, new KafkaTopicProperties(), "test-service")
				.recordAudit("type", "summary", "correlation");
	}

	@Test
	void swallowsAsynchronousFailureWithoutBlockingCaller() {
		when(template.send(anyString(), anyString(), any(AuditEvent.class)))
				.thenReturn(CompletableFuture.failedFuture(new IllegalStateException("async failure")));
		new AuditService(template, new KafkaTopicProperties(), "test-service")
				.recordAudit("type", "summary", "correlation");
	}
}
