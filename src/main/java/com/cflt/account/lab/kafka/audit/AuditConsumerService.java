package com.cflt.account.lab.kafka.audit;

import java.time.Instant;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.cflt.account.lab.dto.AuditEvent;
import com.cflt.account.lab.enums.AuditEventCategory;
import com.cflt.account.lab.repository.AuditLogRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
@RequiredArgsConstructor
public class AuditConsumerService {

    private final AuditLogRepository auditLogRepository;

    @KafkaListener(
            topics            = "${spring.kafka.topics.audit}",
            groupId           = "${app.kafka.audit.group-id:audit-group}",
            containerFactory  = "auditKafkaListenerContainerFactory")
    @Transactional
    public void consumeAudit(ConsumerRecord<String, AuditEvent> record) {
        AuditEvent event = record.value();
        if (event == null) {
            log.warn("Received null AuditEvent on audit-topic at partition={} offset={}",
                    record.partition(), record.offset());
            return;
        }

        log.debug("Received audit event [auditId={}] [eventType={}] [correlationId={}]",
                event.auditId(), event.eventType(), event.correlationId());

        String category   = event.category() != null ? event.category().name() : AuditEventCategory.SYSTEM.name();
        Instant eventTime = event.occurredAt() != null
                ? event.occurredAt()
                : Instant.ofEpochMilli(record.timestamp());

        int inserted = auditLogRepository.insertIfAbsent(
                event.auditId(),
                event.eventType(),
                category,
                event.correlationId(),
                event.summary(),
                event.actorId(),
                eventTime,
                Instant.now());

        if (inserted == 0) {
            log.debug("Duplicate audit event skipped [auditId={}]", event.auditId());
            return;
        }

        log.info("Persisted audit event [auditId={}] [eventType={}] [category={}] [correlationId={}]",
                event.auditId(), event.eventType(), category, event.correlationId());
    }
}
