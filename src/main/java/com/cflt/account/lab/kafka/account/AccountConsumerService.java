package com.cflt.account.lab.kafka.account;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import com.cflt.account.lab.config.NotificationChannelProperties;
import com.cflt.account.lab.dto.AccountDto;
import com.cflt.account.lab.dto.NotificationEvent;
import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.NotificationChannel;
import com.cflt.account.lab.enums.NotificationEventType;
import com.cflt.account.lab.kafka.audit.AuditService;
import com.cflt.account.lab.kafka.monitor.MonitoringMetricsService;
import com.cflt.account.lab.kafka.notification.NotificationProducerService;
import com.cflt.account.lab.repository.ProcessedAccountEventRepository;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
public class AccountConsumerService {

	private final Validator validator;
	private final AccountService accountService;
	private final ProcessedAccountEventRepository processedAccountEventRepository;
	private final boolean logFullPayload;
	private final AuditService auditService;
	private final MonitoringMetricsService monitoringMetricsService;
	private final NotificationProducerService notificationProducerService;
	private final NotificationChannelProperties channelProperties;

	public AccountConsumerService(
			Validator validator,
			AccountService accountService,
			ProcessedAccountEventRepository processedAccountEventRepository,
			@Value("${app.kafka.consumer.log-full-payload:false}") boolean logFullPayload,
			AuditService auditService,
			MonitoringMetricsService monitoringMetricsService,
			NotificationProducerService notificationProducerService,
			NotificationChannelProperties channelProperties) {
		this.validator = validator;
		this.accountService = accountService;
		this.processedAccountEventRepository = processedAccountEventRepository;
		this.logFullPayload = logFullPayload;
		this.auditService = auditService;
		this.monitoringMetricsService = monitoringMetricsService;
		this.notificationProducerService = notificationProducerService;
		this.channelProperties = channelProperties;
	}

	@KafkaListener(
			topics = "${spring.kafka.topics.accounts}",
			groupId = "${spring.kafka.consumer.group-id}",
			containerFactory = "accountsKafkaListenerContainerFactory")
	@Transactional
	public void consumeAccount(ConsumerRecord<String, AccountDto> record) {
		monitoringMetricsService.recordConsumedEvent();
		TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
			@Override
			public void afterCompletion(int status) {
				if (status == TransactionSynchronization.STATUS_COMMITTED) {
					monitoringMetricsService.recordCommittedTransaction();
				} else {
					monitoringMetricsService.recordFailedTransaction();
				}
			}
		});
		processAccount(record);
	}

	private void processAccount(ConsumerRecord<String, AccountDto> record) {
		AccountDto account = record.value();
		if (account == null) {
			throw new IllegalArgumentException("Account event value must not be null");
		}

		Set<ConstraintViolation<AccountDto>> violations = validator.validate(account);
		if (!violations.isEmpty()) {
			throw new ConstraintViolationException("Invalid account event", violations);
		}

		UUID eventId = eventId(record);
		String correlationId = headerValue(record, "correlationId");
		if (correlationId == null || correlationId.isBlank()) {
			correlationId = eventId.toString();
		}
		Instant occurredAt = occurredAt(record, account);
		String eventType = headerValue(record, "eventType");
		if (eventType == null || eventType.isBlank()) {
			eventType = record.value().status().name();
		}

		int eventInserted = processedAccountEventRepository.insertIfAbsent(
				eventId,
				eventType,
				account.accountNumber(),
				correlationId,
				occurredAt,
				Instant.now());
		if (eventInserted == 0) {
			log.info("Skipped previously processed account event eventId={}", eventId);
			return;
		}

		boolean inserted = accountService.saveIfAbsent(account);
		String auditSummary = "accountId=%s, accountType=%s, status=%s, currency=%s".formatted(
				account.accountId(),
				account.accountType(),
				account.status(),
				account.currency());
		String auditCorrelationId = correlationId;
		String notifCorrelationId = correlationId;
		TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
			@Override
			public void afterCommit() {
				auditService.recordAudit("ACCOUNT_MSG_CONSUMED", auditSummary, auditCorrelationId);
			}
		});

		List<NotificationChannel> enabledChannels = channelProperties.getEnabledChannels();
		TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
			@Override
			public void afterCommit() {
				for (NotificationChannel channel : enabledChannels) {
					try {
						NotificationEvent event = buildNotificationEvent(account, notifCorrelationId, occurredAt, eventId, channel);
						notificationProducerService.publish(event);
					} catch (Exception ex) {
						log.error("Failed to publish {} notification for accountId={}: {}",
								channel, account.accountId(), ex.getMessage(), ex);
					}
				}
			}
		});

		if (!inserted) {
			log.info("Recorded account event for an existing account eventId={} accountId={}",
					eventId, account.accountId());
		}

		if (logFullPayload) {
			log.info("Persisted account event payload eventId={}: {}", eventId, account);
			return;
		}

		log.info("Persisted account event eventId={} accountId={} accountNumber={} type={} status={} currency={}",
				eventId,
				account.accountId(),
				maskAccountNumber(account.accountNumber()),
				account.accountType(),
				account.status(),
				account.currency());
	}

	private static UUID eventId(ConsumerRecord<String, AccountDto> record) {
		String eventIdHeader = headerValue(record, "eventId");
		if (eventIdHeader != null && !eventIdHeader.isBlank()) {
			try {
				return UUID.fromString(eventIdHeader);
			} catch (IllegalArgumentException ex) {
				throw new IllegalArgumentException("Account event has an invalid eventId header", ex);
			}
		}

		String sourceIdentity = record.topic() + ":" + record.partition() + ":" + record.offset();
		return UUID.nameUUIDFromBytes(sourceIdentity.getBytes(StandardCharsets.UTF_8));
	}

	private static Instant occurredAt(ConsumerRecord<String, AccountDto> record, AccountDto account) {
		String occurredAtHeader = headerValue(record, "occurredAt");
		if (occurredAtHeader != null && !occurredAtHeader.isBlank()) {
			try {
				return Instant.parse(occurredAtHeader);
			} catch (java.time.format.DateTimeParseException ex) {
				throw new IllegalArgumentException("Account event has an invalid occurredAt header", ex);
			}
		}
		if (account.createdAt() != null) {
			return account.createdAt();
		}
		return record.timestamp() >= 0 ? Instant.ofEpochMilli(record.timestamp()) : Instant.now();
	}

	private static String headerValue(ConsumerRecord<String, AccountDto> record, String name) {
		Header header = record.headers().lastHeader(name);
		return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
	}

	private static String maskAccountNumber(String accountNumber) {
		int visibleDigits = Math.min(4, accountNumber.length());
		return "*".repeat(accountNumber.length() - visibleDigits)
				+ accountNumber.substring(accountNumber.length() - visibleDigits);
	}

	private static NotificationEvent buildNotificationEvent(
			AccountDto account, String correlationId, Instant occurredAt,
			UUID accountEventId, NotificationChannel channel) {
		String channelEventId = UUID.nameUUIDFromBytes(
				(channel.name() + ":" + accountEventId).getBytes(StandardCharsets.UTF_8)).toString();
		return new NotificationEvent(
				channelEventId,
				correlationId,
				toNotificationEventType(account.status()),
				account.accountId(),
				account.accountNumber(),
				account.customerId(),
				account.email(),
				account.accountHolderName(),
				account.phoneNumber(),
				channel,
				occurredAt,
				Map.of(
						"accountType", account.accountType().name(),
						"currency", account.currency()));
	}

	private static NotificationEventType toNotificationEventType(AccountStatus status) {
		return switch (status) {
			case PENDING   -> NotificationEventType.ACCOUNT_PENDING;
			case ACTIVE    -> NotificationEventType.ACCOUNT_ACTIVE;
			case DORMANT   -> NotificationEventType.ACCOUNT_DORMANT;
			case FROZEN    -> NotificationEventType.ACCOUNT_FROZEN;
			case SUSPENDED -> NotificationEventType.ACCOUNT_SUSPENDED;
			case CLOSED    -> NotificationEventType.ACCOUNT_CLOSED;
		};
	}
}
