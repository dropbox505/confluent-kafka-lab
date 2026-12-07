package com.cflt.account.lab.repository;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import com.cflt.account.lab.entity.NotificationHistoryEntity;
import com.cflt.account.lab.enums.NotificationStatus;

@Repository
public interface NotificationHistoryRepository extends JpaRepository<NotificationHistoryEntity, UUID> {

    /**
     * Idempotent insert: inserts a PENDING record for the given eventId.
     * Returns 1 on first insert, 0 if the eventId already exists.
     */
    @Modifying
    @Query(nativeQuery = true, value = """
            INSERT INTO notification_history
                (id, event_id, event_type, account_id, account_number, customer_id,
                 recipient_email, recipient_name, recipient_phone, channel, status, correlation_id,
                 occurred_at, processed_at)
            VALUES
                (gen_random_uuid(), :eventId, :eventType, :accountId, :accountNumber, :customerId,
                 :recipientEmail, :recipientName, :recipientPhone, :channel, 'PENDING', :correlationId,
                 :occurredAt, :processedAt)
            ON CONFLICT (event_id) DO NOTHING
            """)
    int insertIfAbsent(
            @Param("eventId")        String eventId,
            @Param("eventType")      String eventType,
            @Param("accountId")      String accountId,
            @Param("accountNumber")  String accountNumber,
            @Param("customerId")     String customerId,
            @Param("recipientEmail") String recipientEmail,
            @Param("recipientName")  String recipientName,
            @Param("recipientPhone") String recipientPhone,
            @Param("channel")        String channel,
            @Param("correlationId")  String correlationId,
            @Param("occurredAt")     Instant occurredAt,
            @Param("processedAt")    Instant processedAt);

    @Modifying
    @Query("""
            UPDATE NotificationHistoryEntity n
            SET n.status = :status, n.errorMessage = :errorMessage, n.processedAt = :processedAt
            WHERE n.eventId = :eventId
            """)
    void updateStatus(
            @Param("eventId") String eventId,
            @Param("status") NotificationStatus status,
            @Param("errorMessage") String errorMessage,
            @Param("processedAt") Instant processedAt);

    Page<NotificationHistoryEntity> findByOrderByProcessedAtDesc(Pageable pageable);

    Page<NotificationHistoryEntity> findByStatusOrderByProcessedAtDesc(
            NotificationStatus status, Pageable pageable);

    Page<NotificationHistoryEntity> findByEventTypeOrderByProcessedAtDesc(
            com.cflt.account.lab.enums.NotificationEventType eventType, Pageable pageable);

    java.util.Optional<NotificationHistoryEntity> findByEventId(String eventId);

    List<NotificationHistoryEntity> findByAccountNumber(String accountNumber);

    List<NotificationHistoryEntity> findByAccountIdOrderByProcessedAtDesc(String accountId);

    long countByStatus(NotificationStatus status);
}
