package com.cflt.account.lab.kafka.notification;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import com.cflt.account.lab.dto.NotificationEvent;
import com.cflt.account.lab.enums.NotificationStatus;
import com.cflt.account.lab.kafka.audit.AuditService;
import com.cflt.account.lab.repository.NotificationHistoryRepository;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
public class NotificationConsumerService {

    private final Validator validator;
    private final NotificationHistoryRepository notificationHistoryRepository;
    private final EmailNotificationService emailNotificationService;
    private final SmsNotificationService smsNotificationService;
    private final PushNotificationService pushNotificationService;
    private final AuditService auditService;

    public NotificationConsumerService(
            Validator validator,
            NotificationHistoryRepository notificationHistoryRepository,
            EmailNotificationService emailNotificationService,
            SmsNotificationService smsNotificationService,
            PushNotificationService pushNotificationService,
            AuditService auditService) {
        this.validator = validator;
        this.notificationHistoryRepository = notificationHistoryRepository;
        this.emailNotificationService = emailNotificationService;
        this.smsNotificationService = smsNotificationService;
        this.pushNotificationService = pushNotificationService;
        this.auditService = auditService;
    }

    @KafkaListener(
            topics = "${spring.kafka.topics.notification}",
            groupId = "${app.kafka.notification.group-id:notification-group}",
            containerFactory = "notificationKafkaListenerContainerFactory")
    @Transactional
    public void consumeNotification(ConsumerRecord<String, NotificationEvent> record) {
        processNotification(record);
    }

    private void processNotification(ConsumerRecord<String, NotificationEvent> record) {
        NotificationEvent event = record.value();
        if (event == null) {
            log.warn("Received null notification event at partition={} offset={}",
                    record.partition(), record.offset());
            return;
        }

        Set<ConstraintViolation<NotificationEvent>> violations = validator.validate(event);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException("Invalid notification event", violations);
        }

        String eventId = resolveEventId(record, event);
        String correlationId = resolveCorrelationId(record, eventId);
        Instant occurredAt = resolveOccurredAt(record, event);

        int inserted = notificationHistoryRepository.insertIfAbsent(
                eventId,
                event.eventType().name(),
                event.accountId(),
                event.accountNumber(),
                event.customerId(),
                event.recipientEmail(),
                event.recipientName(),
                event.recipientPhone(),
                event.channel().name(),
                correlationId,
                occurredAt,
                Instant.now());

        if (inserted == 0) {
            log.info("Skipped duplicate notification event eventId={}", eventId);
            return;
        }

        NotificationStatus status;
        String errorMessage = null;

        try {
            status = dispatch(event);
        } catch (Exception ex) {
            log.error("Notification dispatch failed eventId={}: {}", eventId, ex.getMessage(), ex);
            status = NotificationStatus.FAILED;
            errorMessage = ex.getMessage();
        }

        notificationHistoryRepository.updateStatus(eventId, status, errorMessage, Instant.now());

        NotificationStatus finalStatus = status;
        String auditSummary = "accountId=%s eventType=%s channel=%s status=%s".formatted(
                event.accountId(), event.eventType(), event.channel(), finalStatus);

        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                auditService.recordAudit("NOTIFICATION_" + event.eventType().name(), auditSummary, correlationId);
            }
        });

        log.info("Processed notification eventId={} eventType={} channel={} status={}",
                eventId, event.eventType(), event.channel(), status);
    }

    private NotificationStatus dispatch(NotificationEvent event) {
        return switch (event.channel()) {
            case EMAIL -> {
                if (event.recipientEmail() == null || event.recipientEmail().isBlank()) {
                    log.warn("Skipping EMAIL notification — no recipient email eventId={}", event.eventId());
                    yield NotificationStatus.SKIPPED;
                }
                yield emailNotificationService.send(event);
            }
            case SMS  -> smsNotificationService.send(event);
            case PUSH -> pushNotificationService.send(event);
        };
    }

    private static String resolveEventId(ConsumerRecord<String, NotificationEvent> record, NotificationEvent event) {
        String header = headerValue(record, "eventId");
        if (header != null && !header.isBlank()) {
            return header;
        }
        if (event.eventId() != null && !event.eventId().isBlank()) {
            return event.eventId();
        }
        String sourceIdentity = record.topic() + ":" + record.partition() + ":" + record.offset();
        return UUID.nameUUIDFromBytes(sourceIdentity.getBytes(StandardCharsets.UTF_8)).toString();
    }

    private static String resolveCorrelationId(ConsumerRecord<String, NotificationEvent> record, String fallback) {
        String header = headerValue(record, "correlationId");
        return (header != null && !header.isBlank()) ? header : fallback;
    }

    private static Instant resolveOccurredAt(ConsumerRecord<String, NotificationEvent> record, NotificationEvent event) {
        String header = headerValue(record, "occurredAt");
        if (header != null && !header.isBlank()) {
            try {
                return Instant.parse(header);
            } catch (java.time.format.DateTimeParseException ignored) {
                // fall through to payload
            }
        }
        if (event.occurredAt() != null) {
            return event.occurredAt();
        }
        return record.timestamp() >= 0 ? Instant.ofEpochMilli(record.timestamp()) : Instant.now();
    }

    private static String headerValue(ConsumerRecord<String, NotificationEvent> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
