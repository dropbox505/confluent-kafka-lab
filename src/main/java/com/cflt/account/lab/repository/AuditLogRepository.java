package com.cflt.account.lab.repository;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import com.cflt.account.lab.entity.AuditLogEntity;
import com.cflt.account.lab.enums.AuditEventCategory;

public interface AuditLogRepository extends JpaRepository<AuditLogEntity, UUID> {

    @Modifying
    @Query(value = """
            INSERT INTO audit_log
                (audit_id, event_type, category, correlation_id, summary, actor_id, occurred_at, persisted_at)
            VALUES
                (:auditId, :eventType, :category, :correlationId, :summary, :actorId, :occurredAt, :persistedAt)
            ON CONFLICT (audit_id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(
            @Param("auditId")        String auditId,
            @Param("eventType")      String eventType,
            @Param("category")       String category,
            @Param("correlationId")  String correlationId,
            @Param("summary")        String summary,
            @Param("actorId")        String actorId,
            @Param("occurredAt")     Instant occurredAt,
            @Param("persistedAt")    Instant persistedAt);

    Page<AuditLogEntity> findByOrderByOccurredAtDesc(Pageable pageable);

    Page<AuditLogEntity> findByCategoryOrderByOccurredAtDesc(AuditEventCategory category, Pageable pageable);

    Page<AuditLogEntity> findByEventTypeContainingIgnoreCaseOrderByOccurredAtDesc(String eventType, Pageable pageable);

    Page<AuditLogEntity> findByCategoryAndEventTypeContainingIgnoreCaseOrderByOccurredAtDesc(
            AuditEventCategory category, String eventType, Pageable pageable);

    Optional<AuditLogEntity> findByAuditId(String auditId);

    long countByCategory(AuditEventCategory category);
}
