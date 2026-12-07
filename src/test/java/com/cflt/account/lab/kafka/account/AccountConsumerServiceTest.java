package com.cflt.account.lab.kafka.account;

import static com.cflt.account.lab.TestAccountFixtures.account;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import com.cflt.account.lab.config.NotificationChannelProperties;
import com.cflt.account.lab.dto.AccountDto;
import com.cflt.account.lab.enums.NotificationChannel;
import com.cflt.account.lab.kafka.account.AccountConsumerService;
import com.cflt.account.lab.kafka.account.AccountService;
import com.cflt.account.lab.kafka.audit.AuditService;
import com.cflt.account.lab.kafka.monitor.MonitoringMetricsService;
import com.cflt.account.lab.kafka.notification.NotificationProducerService;
import com.cflt.account.lab.repository.ProcessedAccountEventRepository;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;

class AccountConsumerServiceTest {

	private final Validator validator = mock(Validator.class);
	private final AccountService accountService = mock(AccountService.class);
	private final ProcessedAccountEventRepository eventRepository = mock(ProcessedAccountEventRepository.class);
	private final AuditService auditService = mock(AuditService.class);
	private final MonitoringMetricsService metrics = mock(MonitoringMetricsService.class);
	private final NotificationProducerService notificationProducerService = mock(NotificationProducerService.class);
	private static final NotificationChannelProperties ALL_CHANNELS = channelPropertiesWith(
			NotificationChannel.EMAIL, NotificationChannel.SMS, NotificationChannel.PUSH);
	private AccountConsumerService service;

	@BeforeEach
	void setUp() {
		service = new AccountConsumerService(
				validator, accountService, eventRepository, false, auditService, metrics,
				notificationProducerService, ALL_CHANNELS);
		TransactionSynchronizationManager.initSynchronization();
	}

	@AfterEach
	void clearTransactionState() {
		if (TransactionSynchronizationManager.isSynchronizationActive()) {
			TransactionSynchronizationManager.clearSynchronization();
		}
	}

	@Test
	void consumesValidEventAndDefersAuditUntilCommit() {
		AccountDto dto = account("account-1", "ACCT-000000123");
		UUID eventId = UUID.randomUUID();
		Instant occurredAt = Instant.parse("2026-01-02T03:04:05Z");
		ConsumerRecord<String, AccountDto> record = record(dto);
		record.headers().add("eventId", eventId.toString().getBytes(StandardCharsets.UTF_8));
		record.headers().add("correlationId", "corr-1".getBytes(StandardCharsets.UTF_8));
		record.headers().add("eventType", "ACCOUNT_CREATED".getBytes(StandardCharsets.UTF_8));
		record.headers().add("occurredAt", occurredAt.toString().getBytes(StandardCharsets.UTF_8));
		when(validator.validate(dto)).thenReturn(Set.of());
		when(eventRepository.insertIfAbsent(
				eq(eventId), eq("ACCOUNT_CREATED"), eq(dto.accountNumber()), eq("corr-1"),
				eq(occurredAt), any(Instant.class))).thenReturn(1);
		when(accountService.saveIfAbsent(dto)).thenReturn(true);

		service.consumeAccount(record);

		assertThat(TransactionSynchronizationManager.getSynchronizations()).hasSize(3);
		TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);
		TransactionSynchronizationManager.getSynchronizations()
				.forEach(sync -> sync.afterCompletion(TransactionSynchronization.STATUS_COMMITTED));
		verify(notificationProducerService, times(3)).publish(any());
		verify(auditService).recordAudit(
				"ACCOUNT_MSG_CONSUMED",
				"accountId=account-1, accountType=SAVINGS, status=ACTIVE, currency=USD",
				"corr-1");
		verify(metrics).recordConsumedEvent();
		verify(metrics).recordCommittedTransaction();
		verify(metrics, never()).recordFailedTransaction();
	}

	@Test
	void skipsDuplicateEventAndUsesDeterministicMetadataFallbacks() {
		AccountDto dto = account("account-2", "1234");
		ConsumerRecord<String, AccountDto> record = new ConsumerRecord<>("accounts-topic", 2, 45L, "key", dto);
		when(validator.validate(dto)).thenReturn(Set.of());
		when(eventRepository.insertIfAbsent(any(), eq("ACTIVE"), eq("1234"), any(), eq(dto.createdAt()), any()))
				.thenReturn(0);

		service.consumeAccount(record);

		UUID expectedId = UUID.nameUUIDFromBytes("accounts-topic:2:45".getBytes(StandardCharsets.UTF_8));
		verify(eventRepository).insertIfAbsent(
				eq(expectedId), eq("ACTIVE"), eq("1234"), eq(expectedId.toString()), eq(dto.createdAt()), any());
		verify(accountService, never()).saveIfAbsent(any());
		verify(auditService, never()).recordAudit(any(), any(), any());
		assertThat(TransactionSynchronizationManager.getSynchronizations()).hasSize(1);
	}

	@Test
	void rejectsNullAndInvalidAccountEvents() {
		ConsumerRecord<String, AccountDto> nullRecord =
				new ConsumerRecord<>("accounts-topic", 0, 1L, "key", null);
		assertThatIllegalArgumentException().isThrownBy(() -> service.consumeAccount(nullRecord));

		AccountDto dto = account("invalid", "ACCT-1");
		@SuppressWarnings("unchecked")
		ConstraintViolation<AccountDto> violation = mock(ConstraintViolation.class);
		when(validator.validate(dto)).thenReturn(Set.of(violation));
		assertThatThrownBy(() -> service.consumeAccount(new ConsumerRecord<>("accounts-topic", 0, 2L, "key", dto)))
				.isInstanceOf(ConstraintViolationException.class);
		verify(eventRepository, never()).insertIfAbsent(any(), any(), any(), any(), any(), any());
	}

	@Test
	void rejectsMalformedEventIdAndOccurredAtHeaders() {
		AccountDto dto = account("account-3", "ACCT-000000003");
		when(validator.validate(dto)).thenReturn(Set.of());
		ConsumerRecord<String, AccountDto> badId = recordWithHeader(dto, "eventId", "not-a-uuid");
		assertThatIllegalArgumentException().isThrownBy(() -> service.consumeAccount(badId))
				.withMessage("Account event has an invalid eventId header");

		ConsumerRecord<String, AccountDto> badTime = recordWithHeader(dto, "occurredAt", "yesterday");
		assertThatIllegalArgumentException().isThrownBy(() -> service.consumeAccount(badTime))
				.withMessage("Account event has an invalid occurredAt header");
	}

	@Test
	void usesRecordTimestampWhenAccountHasNoCreationTimeAndSupportsPayloadLogging() {
		AccountDto fixture = account("account-4", "123");
		AccountDto withoutCreatedAt = new AccountDto(
				fixture.accountId(), fixture.accountNumber(), fixture.customerId(), fixture.accountHolderName(),
				fixture.accountType(), fixture.status(), fixture.currency(), fixture.balance(),
				fixture.availableBalance(), fixture.overdraftLimit(), fixture.interestRate(),
				fixture.branchCode(), fixture.bankCode(), fixture.iban(), fixture.email(), fixture.phoneNumber(),
				fixture.openedDate(), fixture.closedDate(), null, null, null, fixture.createdBy(), fixture.updatedBy());
		ConsumerRecord<String, AccountDto> record = mock(ConsumerRecord.class);
		when(record.value()).thenReturn(withoutCreatedAt);
		when(record.topic()).thenReturn("accounts-topic");
		when(record.partition()).thenReturn(1);
		when(record.offset()).thenReturn(9L);
		when(record.timestamp()).thenReturn(1_700_000_000_000L);
		when(record.headers()).thenReturn(new RecordHeaders());
		when(validator.validate(withoutCreatedAt)).thenReturn(Set.of());
		when(eventRepository.insertIfAbsent(any(), any(), any(), any(), any(), any())).thenReturn(1);
		when(accountService.saveIfAbsent(withoutCreatedAt)).thenReturn(false);
		AccountConsumerService verboseService = new AccountConsumerService(
				validator, accountService, eventRepository, true, auditService, metrics,
				notificationProducerService, ALL_CHANNELS);

		verboseService.consumeAccount(record);

		Instant timestamp = Instant.ofEpochMilli(1_700_000_000_000L);
		verify(eventRepository).insertIfAbsent(
				eq(UUID.nameUUIDFromBytes("accounts-topic:1:9".getBytes(StandardCharsets.UTF_8))),
				eq("ACTIVE"), eq("123"), any(), eq(timestamp), any());
		assertThat(TransactionSynchronizationManager.getSynchronizations()).hasSize(3);
		TransactionSynchronizationManager.getSynchronizations()
				.forEach(sync -> sync.afterCompletion(TransactionSynchronization.STATUS_UNKNOWN));
		verify(metrics).recordFailedTransaction();
	}

	@Test
	void fallsBackToInstantNowWhenRecordTimestampIsNegative() {
		AccountDto fixture = account("account-5", "456");
		AccountDto withoutCreatedAt = new AccountDto(
				fixture.accountId(), fixture.accountNumber(), fixture.customerId(), fixture.accountHolderName(),
				fixture.accountType(), fixture.status(), fixture.currency(), fixture.balance(),
				fixture.availableBalance(), fixture.overdraftLimit(), fixture.interestRate(),
				fixture.branchCode(), fixture.bankCode(), fixture.iban(), fixture.email(), fixture.phoneNumber(),
				fixture.openedDate(), fixture.closedDate(), null, null, null, fixture.createdBy(), fixture.updatedBy());
		ConsumerRecord<String, AccountDto> record = mock(ConsumerRecord.class);
		when(record.value()).thenReturn(withoutCreatedAt);
		when(record.topic()).thenReturn("accounts-topic");
		when(record.partition()).thenReturn(0);
		when(record.offset()).thenReturn(99L);
		when(record.timestamp()).thenReturn(-1L);
		when(record.headers()).thenReturn(new RecordHeaders());
		when(validator.validate(withoutCreatedAt)).thenReturn(Set.of());
		when(eventRepository.insertIfAbsent(any(), any(), any(), any(), any(), any())).thenReturn(1);
		when(accountService.saveIfAbsent(withoutCreatedAt)).thenReturn(true);
		Instant beforeCall = Instant.now();

		service.consumeAccount(record);

		org.mockito.ArgumentCaptor<Instant> occurredAtCaptor = org.mockito.ArgumentCaptor.forClass(Instant.class);
		verify(eventRepository).insertIfAbsent(
				any(), any(), any(), any(), occurredAtCaptor.capture(), any());
		assertThat(occurredAtCaptor.getValue()).isAfterOrEqualTo(beforeCall);
	}

	@Test
	void emptyEnabledChannelsProducesNoNotificationPublish() {
		NotificationChannelProperties emptyChannels = channelPropertiesWith();
		AccountConsumerService emptyService = new AccountConsumerService(
				validator, accountService, eventRepository, false, auditService, metrics,
				notificationProducerService, emptyChannels);
		AccountDto dto = account("account-10", "ACCT-000000010");
		ConsumerRecord<String, AccountDto> rec = record(dto);
		when(validator.validate(dto)).thenReturn(Set.of());
		when(eventRepository.insertIfAbsent(any(), any(), any(), any(), any(), any())).thenReturn(1);
		when(accountService.saveIfAbsent(dto)).thenReturn(true);

		emptyService.consumeAccount(rec);
		TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);

		verify(notificationProducerService, never()).publish(any());
	}

	@Test
	void notificationPublishFailureIsSwallowedAndAuditStillFires() {
		AccountDto dto = account("account-11", "ACCT-000000011");
		ConsumerRecord<String, AccountDto> rec = record(dto);
		when(validator.validate(dto)).thenReturn(Set.of());
		when(eventRepository.insertIfAbsent(any(), any(), any(), any(), any(), any())).thenReturn(1);
		when(accountService.saveIfAbsent(dto)).thenReturn(true);
		doThrow(new RuntimeException("broker down")).when(notificationProducerService).publish(any());

		service.consumeAccount(rec);
		TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);

		verify(notificationProducerService, times(3)).publish(any());
		verify(auditService).recordAudit(eq("ACCOUNT_MSG_CONSUMED"), any(), any());
	}

	@Test
	void singleEnabledChannelPublishesExactlyOneNotification() {
		NotificationChannelProperties emailOnly = channelPropertiesWith(NotificationChannel.EMAIL);
		AccountConsumerService singleChannelService = new AccountConsumerService(
				validator, accountService, eventRepository, false, auditService, metrics,
				notificationProducerService, emailOnly);
		AccountDto dto = account("account-12", "ACCT-000000012");
		ConsumerRecord<String, AccountDto> rec = record(dto);
		when(validator.validate(dto)).thenReturn(Set.of());
		when(eventRepository.insertIfAbsent(any(), any(), any(), any(), any(), any())).thenReturn(1);
		when(accountService.saveIfAbsent(dto)).thenReturn(true);

		singleChannelService.consumeAccount(rec);
		TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);

		verify(notificationProducerService, times(1)).publish(any());
	}

	private static ConsumerRecord<String, AccountDto> record(AccountDto account) {
		return new ConsumerRecord<>("accounts-topic", 0, 10L, "key", account);
	}

	private static ConsumerRecord<String, AccountDto> recordWithHeader(
			AccountDto account, String name, String value) {
		ConsumerRecord<String, AccountDto> record = record(account);
		record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
		return record;
	}

	private static NotificationChannelProperties channelPropertiesWith(NotificationChannel... channels) {
		NotificationChannelProperties props = new NotificationChannelProperties();
		props.setEnabledChannels(List.of(channels));
		return props;
	}
}
