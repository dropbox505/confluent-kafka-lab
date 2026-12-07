package com.cflt.account.lab.repository;

import java.time.Instant;
import java.util.UUID;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import com.cflt.account.lab.entity.ProcessedAccountEventEntity;

@Repository
public interface ProcessedAccountEventRepository
        extends JpaRepository<ProcessedAccountEventEntity, UUID> {

    @Modifying
    @Query(value = """
            INSERT INTO processed_account_events
                (event_id, event_type, account_number, correlation_id, occurred_at, processed_at)
            VALUES
                (:eventId, :eventType, :accountNumber, :correlationId, :occurredAt, :processedAt)
            ON CONFLICT (event_id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(
            @Param("eventId") UUID eventId,
            @Param("eventType") String eventType,
            @Param("accountNumber") String accountNumber,
            @Param("correlationId") String correlationId,
            @Param("occurredAt") Instant occurredAt,
            @Param("processedAt") Instant processedAt);

    @Query(value = """
            SELECT COUNT(*) AS "totalProcessed",
                   COUNT(*) FILTER (WHERE processed_at >= :startOfDay) AS "messagesToday"
            FROM processed_account_events
            """, nativeQuery = true)
    DashboardEventCounts countDashboardEventsSince(@Param("startOfDay") Instant startOfDay);

    Page<ProcessedAccountEventEntity> findByProcessedAtGreaterThanEqual(
            Instant processedAt,
            Pageable pageable);

    interface DashboardEventCounts {
        long getTotalProcessed();

        long getMessagesToday();
    }
}
