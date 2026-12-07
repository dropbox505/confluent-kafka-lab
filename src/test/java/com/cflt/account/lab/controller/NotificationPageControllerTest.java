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

import com.cflt.account.lab.entity.NotificationHistoryEntity;
import com.cflt.account.lab.enums.NotificationChannel;
import com.cflt.account.lab.enums.NotificationEventType;
import com.cflt.account.lab.enums.NotificationStatus;
import com.cflt.account.lab.repository.NotificationHistoryRepository;

class NotificationPageControllerTest {

    private final NotificationHistoryRepository repository = mock(NotificationHistoryRepository.class);
    private NotificationPageController controller;

    private static final NotificationHistoryEntity SAMPLE = NotificationHistoryEntity.builder()
            .eventId("evt-id-001")
            .eventType(NotificationEventType.ACCOUNT_ACTIVE)
            .accountId("acct-001")
            .accountNumber("ACCT-000000001")
            .customerId("CUST-10000001")
            .recipientEmail("alice@example.com")
            .recipientName("Alice")
            .channel(NotificationChannel.EMAIL)
            .status(NotificationStatus.SENT)
            .correlationId("corr-001")
            .occurredAt(Instant.parse("2026-01-01T10:00:00Z"))
            .processedAt(Instant.parse("2026-01-01T10:00:01Z"))
            .build();

    @BeforeEach
    void setUp() {
        controller = new NotificationPageController(repository);
        when(repository.count()).thenReturn(100L);
        when(repository.countByStatus(NotificationStatus.SENT)).thenReturn(80L);
        when(repository.countByStatus(NotificationStatus.FAILED)).thenReturn(5L);
        when(repository.countByStatus(NotificationStatus.PENDING)).thenReturn(15L);
    }

    // ── GET /notifications — no filters ──────────────────────────────────

    @Test
    void noFiltersCallsFindAllAndReturnsHistoryView() {
        Page<NotificationHistoryEntity> page = new PageImpl<>(List.of(SAMPLE));
        when(repository.findByOrderByProcessedAtDesc(any(Pageable.class))).thenReturn(page);

        var model = new ExtendedModelMap();
        String view = controller.history(null, null, 0, model);

        assertThat(view).isEqualTo("notifications/history");
        assertThat((Page<?>) model.get("notificationPage")).isEqualTo(page);
        verify(repository).findByOrderByProcessedAtDesc(PageRequest.of(0, 25));
        verify(repository, never()).findByStatusOrderByProcessedAtDesc(any(), any());
        verify(repository, never()).findByEventTypeOrderByProcessedAtDesc(any(), any());
    }

    // ── GET /notifications?status=SENT ───────────────────────────────────

    @Test
    void statusFilterCallsFindByStatus() {
        Page<NotificationHistoryEntity> page = new PageImpl<>(List.of(SAMPLE));
        when(repository.findByStatusOrderByProcessedAtDesc(eq(NotificationStatus.SENT), any()))
                .thenReturn(page);

        var model = new ExtendedModelMap();
        controller.history("SENT", null, 0, model);

        assertThat(model.get("selectedStatus")).isEqualTo("SENT");
        verify(repository).findByStatusOrderByProcessedAtDesc(eq(NotificationStatus.SENT), any());
        verify(repository, never()).findByOrderByProcessedAtDesc(any());
    }

    // ── GET /notifications?status=INVALID ────────────────────────────────

    @Test
    void invalidStatusFallsBackToFindAllAndClearsSelectedStatus() {
        Page<NotificationHistoryEntity> page = new PageImpl<>(List.of(SAMPLE));
        when(repository.findByOrderByProcessedAtDesc(any())).thenReturn(page);

        var model = new ExtendedModelMap();
        controller.history("INVALID_STATUS", null, 0, model);

        verify(repository).findByOrderByProcessedAtDesc(any());
        verify(repository, never()).findByStatusOrderByProcessedAtDesc(any(), any());
        assertThat(model.get("selectedStatus")).isNull();
    }

    // ── GET /notifications?eventType=ACCOUNT_ACTIVE ──────────────────────

    @Test
    void eventTypeFilterCallsFindByEventType() {
        Page<NotificationHistoryEntity> page = new PageImpl<>(List.of(SAMPLE));
        when(repository.findByEventTypeOrderByProcessedAtDesc(eq(NotificationEventType.ACCOUNT_ACTIVE), any()))
                .thenReturn(page);

        var model = new ExtendedModelMap();
        controller.history(null, "ACCOUNT_ACTIVE", 0, model);

        assertThat(model.get("selectedEventType")).isEqualTo("ACCOUNT_ACTIVE");
        verify(repository).findByEventTypeOrderByProcessedAtDesc(eq(NotificationEventType.ACCOUNT_ACTIVE), any());
        verify(repository, never()).findByOrderByProcessedAtDesc(any());
    }

    // ── GET /notifications?eventType=BOGUS ───────────────────────────────

    @Test
    void invalidEventTypeFallsBackToFindAllAndClearsSelectedEventType() {
        Page<NotificationHistoryEntity> page = new PageImpl<>(List.of(SAMPLE));
        when(repository.findByOrderByProcessedAtDesc(any())).thenReturn(page);

        var model = new ExtendedModelMap();
        controller.history(null, "BOGUS_TYPE", 0, model);

        verify(repository).findByOrderByProcessedAtDesc(any());
        verify(repository, never()).findByEventTypeOrderByProcessedAtDesc(any(), any());
        assertThat(model.get("selectedEventType")).isNull();
    }

    // ── Status takes priority over eventType ──────────────────────────────

    @Test
    void statusFilterTakesPriorityOverEventTypeFilter() {
        Page<NotificationHistoryEntity> page = new PageImpl<>(List.of(SAMPLE));
        when(repository.findByStatusOrderByProcessedAtDesc(eq(NotificationStatus.FAILED), any()))
                .thenReturn(page);

        var model = new ExtendedModelMap();
        controller.history("FAILED", "ACCOUNT_ACTIVE", 0, model);

        verify(repository).findByStatusOrderByProcessedAtDesc(eq(NotificationStatus.FAILED), any());
        verify(repository, never()).findByEventTypeOrderByProcessedAtDesc(any(), any());
    }

    // ── GET /notifications?page=2 ─────────────────────────────────────────

    @Test
    void pageParamForwardedToRepository() {
        Page<NotificationHistoryEntity> page = new PageImpl<>(List.of(), PageRequest.of(2, 25), 75L);
        when(repository.findByOrderByProcessedAtDesc(eq(PageRequest.of(2, 25)))).thenReturn(page);

        var model = new ExtendedModelMap();
        controller.history(null, null, 2, model);

        verify(repository).findByOrderByProcessedAtDesc(PageRequest.of(2, 25));
    }

    // ── GET /notifications?page=-1 (negative clipped to 0) ───────────────

    @Test
    void negativePagesClippedToZero() {
        Page<NotificationHistoryEntity> page = new PageImpl<>(List.of());
        when(repository.findByOrderByProcessedAtDesc(eq(PageRequest.of(0, 25)))).thenReturn(page);

        var model = new ExtendedModelMap();
        controller.history(null, null, -1, model);

        verify(repository).findByOrderByProcessedAtDesc(PageRequest.of(0, 25));
    }

    // ── Blank status treated as no filter ─────────────────────────────────

    @Test
    void blankStatusTreatedAsNoFilter() {
        Page<NotificationHistoryEntity> page = new PageImpl<>(List.of());
        when(repository.findByOrderByProcessedAtDesc(any())).thenReturn(page);

        var model = new ExtendedModelMap();
        controller.history("   ", null, 0, model);

        verify(repository).findByOrderByProcessedAtDesc(any());
        verify(repository, never()).findByStatusOrderByProcessedAtDesc(any(), any());
    }

    // ── Blank eventType treated as no filter ──────────────────────────────

    @Test
    void blankEventTypeTreatedAsNoFilter() {
        Page<NotificationHistoryEntity> page = new PageImpl<>(List.of());
        when(repository.findByOrderByProcessedAtDesc(any())).thenReturn(page);

        var model = new ExtendedModelMap();
        controller.history(null, "   ", 0, model);

        verify(repository).findByOrderByProcessedAtDesc(any());
        verify(repository, never()).findByEventTypeOrderByProcessedAtDesc(any(), any());
    }

    // ── Stat counts populated in model ────────────────────────────────────

    @Test
    void statCountsArePopulatedInModel() {
        Page<NotificationHistoryEntity> page = new PageImpl<>(List.of());
        when(repository.findByOrderByProcessedAtDesc(any())).thenReturn(page);

        var model = new ExtendedModelMap();
        controller.history(null, null, 0, model);

        assertThat(model.get("totalCount")).isEqualTo(100L);
        assertThat(model.get("sentCount")).isEqualTo(80L);
        assertThat(model.get("failedCount")).isEqualTo(5L);
        assertThat(model.get("pendingCount")).isEqualTo(15L);
    }

    // ── Enum arrays in model ──────────────────────────────────────────────

    @Test
    void eventTypesAndStatusesArePopulatedInModel() {
        Page<NotificationHistoryEntity> page = new PageImpl<>(List.of());
        when(repository.findByOrderByProcessedAtDesc(any())).thenReturn(page);

        var model = new ExtendedModelMap();
        controller.history(null, null, 0, model);

        assertThat((NotificationEventType[]) model.get("eventTypes"))
                .containsExactly(NotificationEventType.values());
        assertThat((NotificationStatus[]) model.get("statuses"))
                .containsExactly(NotificationStatus.values());
    }

    // ── Empty result set ──────────────────────────────────────────────────

    @Test
    void emptyResultSetIsPassedToModel() {
        Page<NotificationHistoryEntity> empty = new PageImpl<>(List.of());
        when(repository.findByOrderByProcessedAtDesc(any())).thenReturn(empty);

        var model = new ExtendedModelMap();
        controller.history(null, null, 0, model);

        Page<?> result = (Page<?>) model.get("notificationPage");
        assertThat(result.isEmpty()).isTrue();
    }

    // ── Case-insensitive status parsing ───────────────────────────────────

    @Test
    void statusParsingIsCaseInsensitive() {
        Page<NotificationHistoryEntity> page = new PageImpl<>(List.of(SAMPLE));
        when(repository.findByStatusOrderByProcessedAtDesc(eq(NotificationStatus.SENT), any()))
                .thenReturn(page);

        var model = new ExtendedModelMap();
        controller.history("sent", null, 0, model);

        verify(repository).findByStatusOrderByProcessedAtDesc(eq(NotificationStatus.SENT), any());
    }

    // ── Case-insensitive eventType parsing ────────────────────────────────

    @Test
    void eventTypeParsingIsCaseInsensitive() {
        Page<NotificationHistoryEntity> page = new PageImpl<>(List.of(SAMPLE));
        when(repository.findByEventTypeOrderByProcessedAtDesc(eq(NotificationEventType.ACCOUNT_CLOSED), any()))
                .thenReturn(page);

        var model = new ExtendedModelMap();
        controller.history(null, "account_closed", 0, model);

        verify(repository).findByEventTypeOrderByProcessedAtDesc(eq(NotificationEventType.ACCOUNT_CLOSED), any());
    }

    // ── GET /notifications/{eventId} — found ─────────────────────────────

    @Test
    void detailReturnsDetailViewAndPopulatesModel() {
        when(repository.findByEventId("evt-id-001")).thenReturn(Optional.of(SAMPLE));

        var model = new ExtendedModelMap();
        String view = controller.detail("evt-id-001", model);

        assertThat(view).isEqualTo("notifications/detail");
        assertThat(model.get("notification")).isEqualTo(SAMPLE);
    }

    // ── GET /notifications/{eventId} — not found (404) ───────────────────

    @Test
    void detailThrows404WhenEventIdNotFound() {
        when(repository.findByEventId("missing")).thenReturn(Optional.empty());

        var model = new ExtendedModelMap();
        assertThatThrownBy(() -> controller.detail("missing", model))
                .isInstanceOf(ResponseStatusException.class)
                .satisfies(ex -> assertThat(((ResponseStatusException) ex).getStatusCode())
                        .isEqualTo(HttpStatus.NOT_FOUND));
    }

    // ── All notification status filter combinations ───────────────────────

    @Test
    void allValidStatusValuesAreRoutedToStatusFilter() {
        for (NotificationStatus ns : NotificationStatus.values()) {
            Page<NotificationHistoryEntity> page = new PageImpl<>(List.of());
            when(repository.findByStatusOrderByProcessedAtDesc(eq(ns), any())).thenReturn(page);

            var model = new ExtendedModelMap();
            controller.history(ns.name(), null, 0, model);

            assertThat(model.get("selectedStatus")).isEqualTo(ns.name());
            verify(repository).findByStatusOrderByProcessedAtDesc(eq(ns), any());
        }
    }
}
