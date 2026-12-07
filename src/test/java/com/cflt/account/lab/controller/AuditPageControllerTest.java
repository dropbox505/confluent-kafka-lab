package com.cflt.account.lab.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.http.HttpStatus;
import org.springframework.ui.ExtendedModelMap;
import org.springframework.web.server.ResponseStatusException;

import com.cflt.account.lab.entity.AuditLogEntity;
import com.cflt.account.lab.enums.AuditEventCategory;
import com.cflt.account.lab.repository.AuditLogRepository;

class AuditPageControllerTest {

    private final AuditLogRepository repository = mock(AuditLogRepository.class);
    private AuditPageController controller;

    private static final AuditLogEntity SAMPLE = AuditLogEntity.builder()
            .auditId("audit-id-001")
            .eventType("ACCOUNT_CREATED")
            .category(AuditEventCategory.ACCOUNT)
            .correlationId("corr-001")
            .summary("accountId=acct-001")
            .actorId("account-service")
            .occurredAt(Instant.parse("2026-01-01T10:00:00Z"))
            .persistedAt(Instant.parse("2026-01-01T10:00:01Z"))
            .build();

    @BeforeEach
    void setUp() {
        controller = new AuditPageController(repository);
        // common count stubs
        when(repository.count()).thenReturn(10L);
        when(repository.countByCategory(AuditEventCategory.ACCOUNT)).thenReturn(6L);
        when(repository.countByCategory(AuditEventCategory.NOTIFICATION)).thenReturn(3L);
        when(repository.countByCategory(AuditEventCategory.SYSTEM)).thenReturn(1L);
    }

    // ── GET /audit — no filters ───────────────────────────────────────────

    @Test
    void noFiltersCallsFindAllAndReturnsLogView() {
        Page<AuditLogEntity> page = new PageImpl<>(List.of(SAMPLE));
        when(repository.findByOrderByOccurredAtDesc(any(Pageable.class))).thenReturn(page);

        var model = new ExtendedModelMap();
        String view = controller.auditLog(null, null, 0, model);

        assertThat(view).isEqualTo("audit/log");
        assertThat(model.get("auditEvents")).asList().containsExactly(SAMPLE);
        verify(repository).findByOrderByOccurredAtDesc(PageRequest.of(0, 20));
        verify(repository, never()).findByCategoryOrderByOccurredAtDesc(any(), any());
        verify(repository, never()).findByEventTypeContainingIgnoreCaseOrderByOccurredAtDesc(any(), any());
    }

    // ── GET /audit?category=ACCOUNT ───────────────────────────────────────

    @Test
    void categoryFilterCallsFindByCategory() {
        Page<AuditLogEntity> page = new PageImpl<>(List.of(SAMPLE));
        when(repository.findByCategoryOrderByOccurredAtDesc(eq(AuditEventCategory.ACCOUNT), any()))
                .thenReturn(page);

        var model = new ExtendedModelMap();
        String view = controller.auditLog("ACCOUNT", null, 0, model);

        assertThat(view).isEqualTo("audit/log");
        assertThat(model.get("selectedCategory")).isEqualTo("ACCOUNT");
        verify(repository).findByCategoryOrderByOccurredAtDesc(eq(AuditEventCategory.ACCOUNT), any());
        verify(repository, never()).findByOrderByOccurredAtDesc(any());
    }

    // ── GET /audit?search=ACCOUNT_CREATED ─────────────────────────────────

    @Test
    void searchFilterCallsFindByEventTypeContaining() {
        Page<AuditLogEntity> page = new PageImpl<>(List.of(SAMPLE));
        when(repository.findByEventTypeContainingIgnoreCaseOrderByOccurredAtDesc(eq("ACCOUNT_CREATED"), any()))
                .thenReturn(page);

        var model = new ExtendedModelMap();
        controller.auditLog(null, "ACCOUNT_CREATED", 0, model);

        assertThat(model.get("search")).isEqualTo("ACCOUNT_CREATED");
        verify(repository).findByEventTypeContainingIgnoreCaseOrderByOccurredAtDesc(eq("ACCOUNT_CREATED"), any());
        verify(repository, never()).findByOrderByOccurredAtDesc(any());
    }

    // ── GET /audit?category=ACCOUNT&search=CREATED ────────────────────────

    @Test
    void bothFiltersCallFindByCategoryAndEventType() {
        Page<AuditLogEntity> page = new PageImpl<>(List.of(SAMPLE));
        when(repository.findByCategoryAndEventTypeContainingIgnoreCaseOrderByOccurredAtDesc(
                eq(AuditEventCategory.ACCOUNT), eq("CREATED"), any())).thenReturn(page);

        var model = new ExtendedModelMap();
        controller.auditLog("ACCOUNT", "CREATED", 0, model);

        verify(repository).findByCategoryAndEventTypeContainingIgnoreCaseOrderByOccurredAtDesc(
                eq(AuditEventCategory.ACCOUNT), eq("CREATED"), any());
        verify(repository, never()).findByOrderByOccurredAtDesc(any());
        verify(repository, never()).findByCategoryOrderByOccurredAtDesc(any(), any());
    }

    // ── GET /audit?category=BOGUS (invalid enum) ──────────────────────────

    @Test
    void invalidCategoryFallsBackToFindAll() {
        Page<AuditLogEntity> page = new PageImpl<>(List.of(SAMPLE));
        when(repository.findByOrderByOccurredAtDesc(any())).thenReturn(page);

        var model = new ExtendedModelMap();
        controller.auditLog("BOGUS_CATEGORY", null, 0, model);

        verify(repository).findByOrderByOccurredAtDesc(any());
        verify(repository, never()).findByCategoryOrderByOccurredAtDesc(any(), any());
    }

    // ── GET /audit?category= (blank) ──────────────────────────────────────

    @Test
    void blankCategoryTreatedAsNoFilter() {
        Page<AuditLogEntity> page = new PageImpl<>(List.of());
        when(repository.findByOrderByOccurredAtDesc(any())).thenReturn(page);

        var model = new ExtendedModelMap();
        controller.auditLog("   ", null, 0, model);

        verify(repository).findByOrderByOccurredAtDesc(any());
    }

    // ── GET /audit?search= (blank) ────────────────────────────────────────

    @Test
    void blankSearchTreatedAsNoFilter() {
        Page<AuditLogEntity> page = new PageImpl<>(List.of());
        when(repository.findByOrderByOccurredAtDesc(any())).thenReturn(page);

        var model = new ExtendedModelMap();
        controller.auditLog(null, "   ", 0, model);

        verify(repository).findByOrderByOccurredAtDesc(any());
        verify(repository, never()).findByEventTypeContainingIgnoreCaseOrderByOccurredAtDesc(any(), any());
    }

    // ── GET /audit?page=2 (pagination) ────────────────────────────────────

    @Test
    void pageParamIsForwardedToRepository() {
        Page<AuditLogEntity> page = new PageImpl<>(List.of(), PageRequest.of(2, 20), 50L);
        when(repository.findByOrderByOccurredAtDesc(eq(PageRequest.of(2, 20)))).thenReturn(page);

        var model = new ExtendedModelMap();
        controller.auditLog(null, null, 2, model);

        assertThat(model.get("currentPage")).isEqualTo(2);
        assertThat(model.get("totalPages")).isEqualTo(3);
        verify(repository).findByOrderByOccurredAtDesc(PageRequest.of(2, 20));
    }

    // ── GET /audit?page=-5 (negative clipped to 0) ────────────────────────

    @Test
    void negativePagesClippedToZero() {
        Page<AuditLogEntity> page = new PageImpl<>(List.of());
        when(repository.findByOrderByOccurredAtDesc(eq(PageRequest.of(0, 20)))).thenReturn(page);

        var model = new ExtendedModelMap();
        controller.auditLog(null, null, -5, model);

        verify(repository).findByOrderByOccurredAtDesc(PageRequest.of(0, 20));
    }

    // ── Stat counts populated in model ────────────────────────────────────

    @Test
    void statCountsArePopulatedInModel() {
        Page<AuditLogEntity> page = new PageImpl<>(List.of());
        when(repository.findByOrderByOccurredAtDesc(any())).thenReturn(page);

        var model = new ExtendedModelMap();
        controller.auditLog(null, null, 0, model);

        assertThat(model.get("totalCount")).isEqualTo(10L);
        assertThat(model.get("accountCount")).isEqualTo(6L);
        assertThat(model.get("notificationCount")).isEqualTo(3L);
        assertThat(model.get("systemCount")).isEqualTo(1L);
    }

    // ── Pagination flags set correctly ────────────────────────────────────

    @Test
    void paginationFlagsReflectPageState() {
        Page<AuditLogEntity> midPage = new PageImpl<>(List.of(SAMPLE), PageRequest.of(1, 20), 60L);
        when(repository.findByOrderByOccurredAtDesc(any())).thenReturn(midPage);

        var model = new ExtendedModelMap();
        controller.auditLog(null, null, 1, model);

        assertThat(model.get("hasNext")).isEqualTo(true);
        assertThat(model.get("hasPrevious")).isEqualTo(true);
        assertThat(model.get("totalPages")).isEqualTo(3);
    }

    // ── All AuditEventCategory values in model ────────────────────────────

    @Test
    void categoriesModelAttributeContainsAllEnumValues() {
        Page<AuditLogEntity> page = new PageImpl<>(List.of());
        when(repository.findByOrderByOccurredAtDesc(any())).thenReturn(page);

        var model = new ExtendedModelMap();
        controller.auditLog(null, null, 0, model);

        assertThat(model.get("categories")).asList()
                .containsExactlyInAnyOrderElementsOf(Arrays.asList(AuditEventCategory.values()));
    }

    // ── GET /audit/{auditId} — found ─────────────────────────────────────

    @Test
    void detailReturnsDetailViewAndPopulatesModel() {
        when(repository.findByAuditId("audit-id-001")).thenReturn(Optional.of(SAMPLE));

        var model = new ExtendedModelMap();
        String view = controller.auditDetail("audit-id-001", model);

        assertThat(view).isEqualTo("audit/detail");
        assertThat(model.get("audit")).isEqualTo(SAMPLE);
    }

    // ── GET /audit/{auditId} — not found (404) ────────────────────────────

    @Test
    void detailThrows404WhenAuditIdNotFound() {
        when(repository.findByAuditId("missing-id")).thenReturn(Optional.empty());

        var model = new ExtendedModelMap();
        assertThatThrownBy(() -> controller.auditDetail("missing-id", model))
                .isInstanceOf(ResponseStatusException.class)
                .satisfies(ex -> assertThat(((ResponseStatusException) ex).getStatusCode())
                        .isEqualTo(HttpStatus.NOT_FOUND));
    }

    // ── Case-insensitive category parsing ─────────────────────────────────

    @Test
    void categoryParsingIsCaseInsensitive() {
        Page<AuditLogEntity> page = new PageImpl<>(List.of(SAMPLE));
        when(repository.findByCategoryOrderByOccurredAtDesc(eq(AuditEventCategory.NOTIFICATION), any()))
                .thenReturn(page);

        var model = new ExtendedModelMap();
        controller.auditLog("notification", null, 0, model);

        verify(repository).findByCategoryOrderByOccurredAtDesc(eq(AuditEventCategory.NOTIFICATION), any());
    }

    // ── Empty result set ──────────────────────────────────────────────────

    @Test
    void emptyResultSetPopulatesEmptyAuditEventsList() {
        Page<AuditLogEntity> empty = new PageImpl<>(List.of());
        when(repository.findByOrderByOccurredAtDesc(any())).thenReturn(empty);

        var model = new ExtendedModelMap();
        controller.auditLog(null, null, 0, model);

        assertThat((List<?>) model.get("auditEvents")).isEmpty();
        assertThat(model.get("hasNext")).isEqualTo(false);
        assertThat(model.get("hasPrevious")).isEqualTo(false);
        assertThat(model.get("totalPages")).isEqualTo(1);
    }
}
