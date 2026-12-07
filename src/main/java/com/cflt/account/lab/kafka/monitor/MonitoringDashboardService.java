package com.cflt.account.lab.kafka.monitor;

import java.lang.management.ManagementFactory;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;

import org.springframework.boot.availability.ApplicationAvailability;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.stereotype.Service;

import com.cflt.account.lab.kafka.dlq.KafkaLagMonitor;
import com.cflt.account.lab.repository.DlqRetryRepository;
import com.cflt.account.lab.repository.ProcessedAccountEventRepository;

@Service
public class MonitoringDashboardService {

	private final KafkaLagMonitor kafkaLagMonitor;
	private final MonitoringMetricsService metricsService;
	private final ApplicationAvailability applicationAvailability;
	private final ProcessedAccountEventRepository processedAccountEventRepository;
	private final DlqRetryRepository dlqRetryRepository;

	public MonitoringDashboardService(
			KafkaLagMonitor kafkaLagMonitor,
			MonitoringMetricsService metricsService,
			ApplicationAvailability applicationAvailability,
			ProcessedAccountEventRepository processedAccountEventRepository,
			DlqRetryRepository dlqRetryRepository) {
		this.kafkaLagMonitor = kafkaLagMonitor;
		this.metricsService = metricsService;
		this.applicationAvailability = applicationAvailability;
		this.processedAccountEventRepository = processedAccountEventRepository;
		this.dlqRetryRepository = dlqRetryRepository;
	}

	public DashboardMetrics snapshot() {
		KafkaLagMonitor.LagSnapshot lag = kafkaLagMonitor.snapshot();
		MonitoringMetricsService.RateSnapshot rates = metricsService.snapshot();
		Instant startOfDay = LocalDate.now(ZoneOffset.UTC).atStartOfDay(ZoneOffset.UTC).toInstant();
		ProcessedAccountEventRepository.DashboardEventCounts eventCounts =
				processedAccountEventRepository.countDashboardEventsSince(startOfDay);
		Runtime runtime = Runtime.getRuntime();
		long heapUsedBytes = runtime.totalMemory() - runtime.freeMemory();
		long heapMaxBytes = runtime.maxMemory();
		double heapPercent = heapMaxBytes <= 0 ? 0 : heapUsedBytes * 100.0 / heapMaxBytes;
		boolean applicationReady = applicationAvailability.getReadinessState()
				== ReadinessState.ACCEPTING_TRAFFIC;

		return new DashboardMetrics(
				lag.lag(),
				lag.status(),
				lag.message(),
				lag.updatedAt(),
				eventCounts.getMessagesToday(),
				rates.producedPerSecond(),
				rates.consumedPerSecond(),
				rates.transactionTps(),
				rates.failedTransactionsLastMinute(),
				rates.successRatePercent(),
				dlqRetryRepository.countUnresolved(),
				eventCounts.getTotalProcessed(),
				eventCounts.getMessagesToday(),
				rates.kafkaErrorRatePercent(),
				rates.apiLatencyP95Millis(),
				rates.apiRequestsLastMinute(),
				applicationReady,
				processCpuPercent(),
				heapUsedBytes,
				heapMaxBytes,
				heapPercent,
				Instant.now());
	}

	private static Double processCpuPercent() {
		java.lang.management.OperatingSystemMXBean operatingSystem =
				ManagementFactory.getOperatingSystemMXBean();
		if (operatingSystem instanceof com.sun.management.OperatingSystemMXBean processOperatingSystem) {
			double processCpuLoad = processOperatingSystem.getProcessCpuLoad();
			if (processCpuLoad >= 0 && Double.isFinite(processCpuLoad)) {
				return processCpuLoad * 100;
			}
		}
		return null;
	}

	public record DashboardMetrics(
			Long consumerLag,
			String lagStatus,
			String lagMessage,
			Instant lagUpdatedAt,
			long messagesToday,
			double producedPerSecond,
			double consumedPerSecond,
			double transactionTps,
			long failedTransactionsLastMinute,
			Double successRatePercent,
			long dlqMessages,
			long totalTransactionsProcessed,
			long accountEventsToday,
			Double kafkaErrorRatePercent,
			Double apiLatencyP95Millis,
			long apiRequestsLastMinute,
			boolean applicationReady,
			Double processCpuPercent,
			long heapUsedBytes,
			long heapMaxBytes,
			double heapPercent,
			Instant sampledAt) {
	}
}
