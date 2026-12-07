package com.cflt.account.lab.entity;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import com.cflt.account.lab.enums.AuditEventCategory;

class AuditLogEntityTest {

    private static final Instant OCCURRED  = Instant.parse("2026-01-01T10:00:00Z");
    private static final Instant PERSISTED = Instant.parse("2026-01-01T10:00:01Z");

    // ── Builder / all-args ────────────────────────────────────────────────

    @Test
    void builderPopulatesAllFields() {
        UUID id = UUID.randomUUID();
        AuditLogEntity e = AuditLogEntity.builder()
                .id(id)
                .auditId("audit-001")
                .eventType("ACCOUNT_CREATED")
                .category(AuditEventCategory.ACCOUNT)
                .correlationId("corr-001")
                .summary("account id=123 created")
                .actorId("account-service")
                .occurredAt(OCCURRED)
                .persistedAt(PERSISTED)
                .build();

        assertThat(e.getId()).isEqualTo(id);
        assertThat(e.getAuditId()).isEqualTo("audit-001");
        assertThat(e.getEventType()).isEqualTo("ACCOUNT_CREATED");
        assertThat(e.getCategory()).isEqualTo(AuditEventCategory.ACCOUNT);
        assertThat(e.getCorrelationId()).isEqualTo("corr-001");
        assertThat(e.getSummary()).isEqualTo("account id=123 created");
        assertThat(e.getActorId()).isEqualTo("account-service");
        assertThat(e.getOccurredAt()).isEqualTo(OCCURRED);
        assertThat(e.getPersistedAt()).isEqualTo(PERSISTED);
    }

    @Test
    void noArgsConstructorAndSettersWorkCorrectly() {
        AuditLogEntity e = new AuditLogEntity();
        e.setAuditId("audit-002");
        e.setEventType("NOTIFICATION_SENT");
        e.setCategory(AuditEventCategory.NOTIFICATION);
        e.setSummary("notification dispatched");
        e.setActorId("notification-service");
        e.setOccurredAt(OCCURRED);
        e.setPersistedAt(PERSISTED);

        assertThat(e.getAuditId()).isEqualTo("audit-002");
        assertThat(e.getCategory()).isEqualTo(AuditEventCategory.NOTIFICATION);
        assertThat(e.getCorrelationId()).isNull();
    }

    // ── Nullable optional fields ──────────────────────────────────────────

    @Test
    void correlationIdIsOptionalAndDefaultsToNull() {
        AuditLogEntity e = AuditLogEntity.builder()
                .auditId("audit-003")
                .eventType("SYSTEM_STARTUP")
                .category(AuditEventCategory.SYSTEM)
                .summary("system startup")
                .actorId("account-service")
                .occurredAt(OCCURRED)
                .persistedAt(PERSISTED)
                .build();

        assertThat(e.getCorrelationId()).isNull();
    }

    // ── All three category values ─────────────────────────────────────────

    @Test
    void supportsAllAuditEventCategories() {
        for (AuditEventCategory cat : AuditEventCategory.values()) {
            AuditLogEntity e = AuditLogEntity.builder()
                    .auditId(UUID.randomUUID().toString())
                    .eventType("EVENT")
                    .category(cat)
                    .summary("summary")
                    .actorId("actor")
                    .occurredAt(OCCURRED)
                    .persistedAt(PERSISTED)
                    .build();
            assertThat(e.getCategory()).isEqualTo(cat);
        }
    }

    // ── equals / hashCode (Lombok @Data — all fields) ────────────────────

    @Test
    void equalityReflectsAllFields() {
        UUID id = UUID.randomUUID();
        AuditLogEntity a = entity(id, "audit-eq", AuditEventCategory.ACCOUNT);
        AuditLogEntity b = entity(id, "audit-eq", AuditEventCategory.ACCOUNT);
        AuditLogEntity diffAuditId = entity(id, "audit-DIFF", AuditEventCategory.ACCOUNT);
        AuditLogEntity diffCategory = entity(id, "audit-eq", AuditEventCategory.SYSTEM);

        assertThat(a).isEqualTo(b);
        assertThat(a).isNotEqualTo(diffAuditId);
        assertThat(a).isNotEqualTo(diffCategory);
        assertThat(a).isNotEqualTo(null);
        assertThat(a.hashCode()).isEqualTo(b.hashCode());
    }

    @Test
    void twoEntitiesWithNullIdAreEqual() {
        AuditLogEntity a = entity(null, "audit-noid", AuditEventCategory.SYSTEM);
        AuditLogEntity b = entity(null, "audit-noid", AuditEventCategory.SYSTEM);
        assertThat(a).isEqualTo(b);
    }

    // ── toString (Lombok @Data) does not throw ────────────────────────────

    @Test
    void toStringDoesNotThrowAndContainsAuditId() {
        AuditLogEntity e = entity(UUID.randomUUID(), "audit-str", AuditEventCategory.NOTIFICATION);
        assertThat(e.toString()).contains("audit-str");
    }

    // ── Setter mutability ─────────────────────────────────────────────────

    @Test
    void settersOverwritePreviousValues() {
        AuditLogEntity e = entity(UUID.randomUUID(), "audit-mut", AuditEventCategory.ACCOUNT);
        e.setCategory(AuditEventCategory.SYSTEM);
        e.setSummary("updated summary");
        assertThat(e.getCategory()).isEqualTo(AuditEventCategory.SYSTEM);
        assertThat(e.getSummary()).isEqualTo("updated summary");
    }

    // ── Helper ────────────────────────────────────────────────────────────

    private static AuditLogEntity entity(UUID id, String auditId, AuditEventCategory category) {
        return AuditLogEntity.builder()
                .id(id)
                .auditId(auditId)
                .eventType("ACCOUNT_CREATED")
                .category(category)
                .correlationId("corr-x")
                .summary("summary text")
                .actorId("account-service")
                .occurredAt(OCCURRED)
                .persistedAt(PERSISTED)
                .build();
    }
}
