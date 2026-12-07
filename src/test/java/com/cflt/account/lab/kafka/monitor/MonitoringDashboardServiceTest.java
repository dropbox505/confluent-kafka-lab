package com.cflt.account.lab.kafka.monitor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;

import com.cflt.account.lab.kafka.dlq.KafkaLagMonitor;
import com.cflt.account.lab.kafka.monitor.MonitoringDashboardService;
import com.cflt.account.lab.kafka.monitor.MonitoringMetricsService;
import com.cflt.account.lab.repository.DlqRetryRepository;
import com.cflt.account.lab.repository.ProcessedAccountEventRepository;
import org.junit.jupiter.api.Test;
import org.springframework.boot.availability.ApplicationAvailability;
import org.springframework.boot.availability.ReadinessState;

class MonitoringDashboardServiceTest {

	@Test
	void combinesKafkaEventTransactionReadinessAndRuntimeMetrics() {
		KafkaLagMonitor lagMonitor = mock(KafkaLagMonitor.class);
		MonitoringMetricsService metrics = mock(MonitoringMetricsService.class);
		ApplicationAvailability availability = mock(ApplicationAvailability.class);
		ProcessedAccountEventRepository events = mock(ProcessedAccountEventRepository.class);
		DlqRetryRepository dlq = mock(DlqRetryRepository.class);
		Instant updatedAt = Instant.parse("2026-01-01T00:00:00Z");
		when(lagMonitor.snapshot()).thenReturn(new KafkaLagMonitor.LagSnapshot(12L, "OK", "available", updatedAt));
		when(metrics.snapshot()).thenReturn(new MonitoringMetricsService.RateSnapshot(
				2.5, 2.0, 1.5, 3, 80.0, 1.0, 25.0, 60));
		when(availability.getReadinessState()).thenReturn(ReadinessState.ACCEPTING_TRAFFIC);
		ProcessedAccountEventRepository.DashboardEventCounts counts =
				mock(ProcessedAccountEventRepository.DashboardEventCounts.class);
		when(counts.getMessagesToday()).thenReturn(7L);
		when(counts.getTotalProcessed()).thenReturn(99L);
		when(events.countDashboardEventsSince(any(Instant.class))).thenReturn(counts);
		when(dlq.countUnresolved()).thenReturn(4L);

		var dashboard = new MonitoringDashboardService(lagMonitor, metrics, availability, events, dlq).snapshot();

		assertThat(dashboard.consumerLag()).isEqualTo(12L);
		assertThat(dashboard.lagStatus()).isEqualTo("OK");
		assertThat(dashboard.lagUpdatedAt()).isEqualTo(updatedAt);
		assertThat(dashboard.messagesToday()).isEqualTo(7L);
		assertThat(dashboard.accountEventsToday()).isEqualTo(7L);
		assertThat(dashboard.totalTransactionsProcessed()).isEqualTo(99L);
		assertThat(dashboard.producedPerSecond()).isEqualTo(2.5);
		assertThat(dashboard.failedTransactionsLastMinute()).isEqualTo(3L);
		assertThat(dashboard.dlqMessages()).isEqualTo(4L);
		assertThat(dashboard.applicationReady()).isTrue();
		assertThat(dashboard.heapUsedBytes()).isPositive();
		assertThat(dashboard.heapMaxBytes()).isPositive();
		assertThat(dashboard.heapPercent()).isPositive();
		assertThat(dashboard.sampledAt()).isNotNull();
	}

	@Test
	void reportsNotReadyApplicationWithoutInventingConsumerLag() {
		KafkaLagMonitor lagMonitor = mock(KafkaLagMonitor.class);
		MonitoringMetricsService metrics = mock(MonitoringMetricsService.class);
		ApplicationAvailability availability = mock(ApplicationAvailability.class);
		ProcessedAccountEventRepository events = mock(ProcessedAccountEventRepository.class);
		DlqRetryRepository dlq = mock(DlqRetryRepository.class);
		when(lagMonitor.snapshot()).thenReturn(new KafkaLagMonitor.LagSnapshot(
				null, "WAITING", "Not polled", null));
		when(metrics.snapshot()).thenReturn(new MonitoringMetricsService.RateSnapshot(
				0, 0, 0, 0, null, null, null, 0));
		when(availability.getReadinessState()).thenReturn(ReadinessState.REFUSING_TRAFFIC);
		ProcessedAccountEventRepository.DashboardEventCounts counts =
				mock(ProcessedAccountEventRepository.DashboardEventCounts.class);
		when(events.countDashboardEventsSince(any(Instant.class))).thenReturn(counts);
		when(dlq.countUnresolved()).thenReturn(0L);

		var dashboard = new MonitoringDashboardService(lagMonitor, metrics, availability, events, dlq).snapshot();
		assertThat(dashboard.consumerLag()).isNull();
		assertThat(dashboard.applicationReady()).isFalse();
	}
}
