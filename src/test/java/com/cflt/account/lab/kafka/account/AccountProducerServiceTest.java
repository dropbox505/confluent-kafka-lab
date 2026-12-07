package com.cflt.account.lab.kafka.account;

import static com.cflt.account.lab.TestAccountFixtures.account;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.SendResult;
import org.springframework.messaging.Message;

import com.cflt.account.lab.dto.AccountDto;
import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.exception.KafkaPublishException;
import com.cflt.account.lab.kafka.KafkaTopicProperties;
import com.cflt.account.lab.kafka.account.AccountProducerService;
import com.cflt.account.lab.kafka.monitor.MonitoringMetricsService;

class AccountProducerServiceTest {

	@SuppressWarnings("unchecked")
	private final KafkaTemplate<String, AccountDto> accountTemplate = mock(KafkaTemplate.class);
	@SuppressWarnings("unchecked")
	private final KafkaTemplate<String, String> stringTemplate = mock(KafkaTemplate.class);
	private final KafkaTopicProperties topics = new KafkaTopicProperties();
	private final MonitoringMetricsService metrics = mock(MonitoringMetricsService.class);
	private AccountProducerService service;

	@BeforeEach
	void setUp() {
		service = new AccountProducerService(accountTemplate, stringTemplate, topics, metrics);
		when(stringTemplate.send(anyString(), anyString())).thenReturn(java.util.concurrent.CompletableFuture.completedFuture(null));
	}

	@Test
	void publishesAccountWithValidEventHeadersAndRecordsSuccess() throws Exception {
		AccountDto dto = account("account-id", "ACCT-000000001");
		RecordMetadata metadata = mock(RecordMetadata.class);
		when(metadata.partition()).thenReturn(2);
		when(metadata.offset()).thenReturn(19L);
		SendResult<String, AccountDto> result = mock(SendResult.class);
		when(result.getRecordMetadata()).thenReturn(metadata);
		when(accountTemplate.send(any(Message.class))).thenReturn(CompletableFuture.completedFuture(result));

		service.sendAccountDtoMessage(dto);

		var captor = org.mockito.ArgumentCaptor.forClass(Message.class);
		verify(accountTemplate).send(captor.capture());
		Message<?> message = captor.getValue();
		String eventIdHeader = (String) message.getHeaders().get("eventId");
		assertThat(message.getPayload()).isEqualTo(dto);
		assertThat(message.getHeaders().get(KafkaHeaders.TOPIC)).isEqualTo(topics.getAccounts());
		assertThat(message.getHeaders().get(KafkaHeaders.KEY)).isEqualTo(dto.accountId());
		assertThat(eventIdHeader).isNotNull();
		assertThat(java.util.UUID.fromString(eventIdHeader)).isNotNull();
		assertThat(message.getHeaders().get("correlationId")).isEqualTo(eventIdHeader);
		assertThat(message.getHeaders().get("eventType")).isEqualTo("ACCOUNT_ACTIVE");
		assertThat(message.getHeaders().get("occurredAt")).isNotNull();
		verify(metrics).recordProducedEvent();
	}

	@Test
	void sendNotificationLogsAsyncFailureWithoutThrowingToCaller() {
		when(stringTemplate.send(anyString(), anyString()))
				.thenReturn(java.util.concurrent.CompletableFuture.failedFuture(
						new RuntimeException("broker failed")));
		service.sendNotification("notify-payload");
		verify(stringTemplate).send(topics.getNotification(), "notify-payload");
	}

	@Test
	void rejectsMissingAccountPayloadOrIdentifier() {
		assertThatIllegalArgumentException()
				.isThrownBy(() -> service.sendAccountDtoMessage(null))
				.withMessage("AccountDto payload must not be null");
		AccountDto dto = new AccountDto(
				" ", "ACCT-1", "customer", "name", com.cflt.account.lab.enums.AccountType.SAVINGS,
				com.cflt.account.lab.enums.AccountStatus.ACTIVE, "USD", java.math.BigDecimal.ZERO,
				java.math.BigDecimal.ZERO, java.math.BigDecimal.ZERO, java.math.BigDecimal.ZERO,
				null, null, null, null, null, java.time.LocalDate.now(), null, null, null, null, null, null);
		assertThatIllegalArgumentException()
				.isThrownBy(() -> service.sendAccountDtoMessage(dto))
				.withMessage("AccountDto accountId must not be blank");
		org.mockito.Mockito.verifyNoInteractions(accountTemplate);
	}

	@Test
	void wrapsAsynchronousPublishFailureAndTracksMetric() {
		when(accountTemplate.send(any(Message.class)))
				.thenReturn(CompletableFuture.failedFuture(new ExecutionException("broker failed", null)));

		assertThatThrownBy(() -> service.sendAccountDtoMessage(account("id-1", "ACCT-000000001")))
				.isInstanceOf(KafkaPublishException.class)
				.hasMessage("Failed to publish account event");
		verify(metrics).recordProducerFailure();
	}

	@Test
	void tracksAndRestoresInterruptWhenPublishWaitIsInterrupted() {
		CompletableFuture<SendResult<String, AccountDto>> interruptedFuture = new CompletableFuture<>() {
			@Override
			public SendResult<String, AccountDto> get() throws InterruptedException {
				throw new InterruptedException("cancelled");
			}
		};
		when(accountTemplate.send(any(Message.class))).thenReturn(interruptedFuture);

		assertThatThrownBy(() -> service.sendAccountDtoMessage(account("id-1", "ACCT-000000001")))
				.isInstanceOf(KafkaPublishException.class)
				.hasMessage("Publishing the account event was interrupted");
		assertThat(Thread.currentThread().isInterrupted()).isTrue();
		Thread.interrupted();
		verify(metrics).recordProducerFailure();
	}

	@Test
	void eventTypeHeaderReflectsNonActiveAccountStatus() throws Exception {
		AccountDto pendingAccount = account("pending-id", "ACCT-000000002", AccountStatus.PENDING);
		RecordMetadata metadata = mock(RecordMetadata.class);
		when(metadata.partition()).thenReturn(0);
		when(metadata.offset()).thenReturn(1L);
		SendResult<String, AccountDto> result = mock(SendResult.class);
		when(result.getRecordMetadata()).thenReturn(metadata);
		when(accountTemplate.send(any(Message.class))).thenReturn(CompletableFuture.completedFuture(result));

		service.sendAccountDtoMessage(pendingAccount);

		var captor = org.mockito.ArgumentCaptor.forClass(Message.class);
		verify(accountTemplate).send(captor.capture());
		assertThat(captor.getValue().getHeaders().get("eventType")).isEqualTo("ACCOUNT_PENDING");
	}

	@Test
	void sendNotificationPublishesToNotificationTopicWithGivenPayload() {
		service.sendNotification("hello-kafka");
		verify(stringTemplate).send(topics.getNotification(), "hello-kafka");
	}

	@Test
	void wrapsImmediateKafkaFailureAndPublishesNotifications() {
		doThrow(new KafkaException("broker unavailable"))
				.when(accountTemplate).send(any(Message.class));
		assertThatThrownBy(() -> service.sendAccountDtoMessage(account("id-1", "ACCT-000000001")))
				.isInstanceOf(KafkaPublishException.class);
		verify(metrics).recordProducerFailure();

		service.sendNotification("deployment completed");
		verify(stringTemplate).send(topics.getNotification(), "deployment completed");
	}
}
