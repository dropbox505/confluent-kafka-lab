package com.cflt.account.lab.kafka.account;

import java.util.UUID;
import java.time.Instant;
import java.util.concurrent.ExecutionException;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.SendResult;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

import com.cflt.account.lab.dto.AccountDto;
import com.cflt.account.lab.exception.KafkaPublishException;
import com.cflt.account.lab.kafka.KafkaTopicProperties;
import com.cflt.account.lab.kafka.monitor.MonitoringMetricsService;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
public class AccountProducerService {

	private final KafkaTemplate<String, AccountDto> acctKafkaTemplate;
	private final KafkaTemplate<String, String> kafkaStringTemplate;
	private final KafkaTopicProperties topicProperties;
	private final MonitoringMetricsService monitoringMetricsService;
	public static final String ACCOUNT_EVENT_PREFIX = "ACCOUNT_";

	// Explicit constructor so we can use @Qualifier on the AccountDto template bean
	public AccountProducerService(
			@Qualifier("acctKafkaTemplate") KafkaTemplate<String, AccountDto> acctKafkaTemplate,
			@Qualifier("kafkaStringTemplate") KafkaTemplate<String, String> kafkaStringTemplate,
			KafkaTopicProperties topicProperties,
			MonitoringMetricsService monitoringMetricsService) {
		this.acctKafkaTemplate = acctKafkaTemplate;
		this.kafkaStringTemplate = kafkaStringTemplate;
		this.topicProperties = topicProperties;
		this.monitoringMetricsService = monitoringMetricsService;

	}
	
	 // ─── AccountDTO JSON Publishing ─────────────────────────────────────────────

    /**
     * Publishes a {@link AccountDto} domain object as a JSON event to the accountDto topic.
     *
     * @param accountDto the domain object to publish
     * @throws IllegalArgumentException if superHero is null
     */
    public void sendAccountDtoMessage(AccountDto accountDto) {
        if (accountDto == null) {
            throw new IllegalArgumentException("AccountDto payload must not be null");
        }
        if (accountDto.accountId() == null || accountDto.accountId().isBlank()) {
            throw new IllegalArgumentException("AccountDto accountId must not be blank");
        }

        UUID eventId = UUID.randomUUID();
        String correlationId = eventId.toString();
        Instant occurredAt = Instant.now();
        log.info("Publishing account event [eventId={} correlationId={}]", eventId, correlationId);

        Message<AccountDto> kafkaMessage = MessageBuilder
                .withPayload(accountDto)
                .setHeader(KafkaHeaders.TOPIC, topicProperties.getAccounts())
                .setHeader(KafkaHeaders.KEY, accountDto.accountId())
                .setHeader("eventId", eventId.toString())
				.setHeader("eventType", ACCOUNT_EVENT_PREFIX + accountDto.status().name())
                .setHeader("occurredAt", occurredAt.toString())
                .setHeader("correlationId", correlationId)
                .build();

        try {
            SendResult<String, AccountDto> result = acctKafkaTemplate.send(kafkaMessage).get();
            monitoringMetricsService.recordProducedEvent();
            log.info("Account event published [eventId={} correlationId={}] partition={} offset={}",
                    eventId,
                    correlationId,
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
        } catch (InterruptedException ex) {
            monitoringMetricsService.recordProducerFailure();
            Thread.currentThread().interrupt();
            throw new KafkaPublishException("Publishing the account event was interrupted", ex);
        } catch (ExecutionException | KafkaException ex) {
            monitoringMetricsService.recordProducerFailure();
            log.error("Failed to publish account event [correlationId={}]", correlationId, ex);
            throw new KafkaPublishException("Failed to publish account event", ex);
        }
    }

    // ─── Notification Publishing ───────────────────────────────────────────────

    /**
     * Publishes a notification message to the notification topic.
     *
     * @param notification the notification payload
     */
    public void sendNotification(String notification) {
        log.info("Publishing notification to topic={}", topicProperties.getNotification());
        kafkaStringTemplate.send(topicProperties.getNotification(), notification)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish notification to topic={}", topicProperties.getNotification(), ex);
                    }
                });
    }

}
