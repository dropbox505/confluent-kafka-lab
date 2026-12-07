package com.cflt.account.lab.kafka.audit;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.cflt.account.lab.dto.AuditEvent;
import com.cflt.account.lab.enums.AuditEventCategory;
import com.cflt.account.lab.kafka.KafkaTopicProperties;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
public class AuditService {

    private final KafkaTemplate<String, AuditEvent> auditKafkaTemplate;
    private final KafkaTopicProperties topicProperties;
    private final String applicationName;

    public AuditService(
            @Qualifier("auditKafkaTemplate") KafkaTemplate<String, AuditEvent> auditKafkaTemplate,
            KafkaTopicProperties topicProperties,
            @Value("${spring.application.name:account-service}") String applicationName) {
        this.auditKafkaTemplate = auditKafkaTemplate;
        this.topicProperties    = topicProperties;
        this.applicationName    = applicationName;
    }

    /**
     * Asynchronously publishes a structured audit event to the audit Kafka topic.
     *
     * @param eventType      the type of event (e.g., {@code ACCOUNT_MSG_CONSUMED})
     * @param payloadSummary a brief, non-sensitive summary of the processed payload
     * @param correlationId  the correlation ID from the originating message header
     */
    public void recordAudit(String eventType, String payloadSummary, String correlationId) {
        // Deterministic ID: same eventType+correlationId always yields same auditId,
        // enabling ON CONFLICT DO NOTHING to absorb replayed afterCommit callbacks.
        String auditId = UUID.nameUUIDFromBytes(
                (eventType + ":" + correlationId).getBytes(StandardCharsets.UTF_8)).toString();
        AuditEvent event = new AuditEvent(
                auditId,
                eventType,
                classifyEventType(eventType),
                correlationId,
                payloadSummary,
                applicationName,
                Instant.now(),
                null);

        log.debug("Publishing audit event [auditId={}] [eventType={}] [correlationId={}]",
                event.auditId(), eventType, correlationId);
        try {
            auditKafkaTemplate.send(topicProperties.getAudit(), correlationId, event)
                    .whenComplete((result, failure) -> {
                        if (failure != null) {
                            log.error("Failed to publish audit event [eventType={}] [correlationId={}]",
                                    eventType, correlationId, failure);
                        } else {
                            log.debug("Published audit event [eventType={}] [correlationId={}] partition={} offset={}",
                                    eventType,
                                    correlationId,
                                    result.getRecordMetadata().partition(),
                                    result.getRecordMetadata().offset());
                        }
                    });
        } catch (KafkaException ex) {
            log.error("Failed to submit audit event [eventType={}] [correlationId={}]",
                    eventType, correlationId, ex);
        }
    }

    private static AuditEventCategory classifyEventType(String eventType) {
        if (eventType != null && eventType.startsWith("NOTIFICATION_")) {
            return AuditEventCategory.NOTIFICATION;
        }
        if (eventType != null && eventType.startsWith("ACCOUNT_")) {
            return AuditEventCategory.ACCOUNT;
        }
        return AuditEventCategory.SYSTEM;
    }
}
