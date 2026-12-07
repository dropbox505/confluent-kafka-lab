package com.cflt.account.lab.kafka.monitor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;

import com.cflt.account.lab.kafka.monitor.MonitoringMetricsService;

class MonitoringMetricsServiceTest {

	@Test
	void reportsRollingRatesAndApiLatencyPercentile() {
		AtomicLong clock = new AtomicLong();
		MonitoringMetricsService metrics = new MonitoringMetricsService(clock::get);

		clock.set(TimeUnit.SECONDS.toNanos(10));
		metrics.recordProducedEvent();
		metrics.recordConsumedEvent();
		metrics.recordCommittedTransaction();
		metrics.recordApiLatency(TimeUnit.MILLISECONDS.toNanos(20));
		metrics.recordApiLatency(TimeUnit.MILLISECONDS.toNanos(100));

		clock.set(TimeUnit.SECONDS.toNanos(20));
		MonitoringMetricsService.RateSnapshot snapshot = metrics.snapshot();

		assertEquals(0.05, snapshot.producedPerSecond(), 0.0001);
		assertEquals(0.05, snapshot.consumedPerSecond(), 0.0001);
		assertEquals(0.05, snapshot.transactionTps(), 0.0001);
		assertEquals(100.0, snapshot.successRatePercent(), 0.0001);
		assertEquals(0.0, snapshot.kafkaErrorRatePercent(), 0.0001);
		assertEquals(100.0, snapshot.apiLatencyP95Millis(), 0.0001);
		assertEquals(2, snapshot.apiRequestsLastMinute());
	}

	@Test
	void reportsFailedTransactionsAndOperationErrorRate() {
		AtomicLong clock = new AtomicLong();
		MonitoringMetricsService metrics = new MonitoringMetricsService(clock::get);
		metrics.recordConsumedEvent();
		metrics.recordConsumedEvent();
		metrics.recordConsumedEvent();
		metrics.recordConsumedEvent();
		metrics.recordCommittedTransaction();
		metrics.recordCommittedTransaction();
		metrics.recordCommittedTransaction();
		metrics.recordFailedTransaction();
		metrics.recordProducedEvent();
		metrics.recordProducedEvent();
		metrics.recordProducerFailure();

		MonitoringMetricsService.RateSnapshot snapshot = metrics.snapshot();

		assertEquals(1, snapshot.failedTransactionsLastMinute());
		assertEquals(75.0, snapshot.successRatePercent(), 0.0001);
		assertEquals(200.0 / 7, snapshot.kafkaErrorRatePercent(), 0.0001);
	}

	@Test
	void removesEventsAndLatencySamplesOutsideTheRollingWindow() {
		AtomicLong clock = new AtomicLong();
		MonitoringMetricsService metrics = new MonitoringMetricsService(clock::get);
		metrics.recordProducedEvent();
		metrics.recordApiLatency(TimeUnit.MILLISECONDS.toNanos(25));

		clock.set(TimeUnit.SECONDS.toNanos(61));
		MonitoringMetricsService.RateSnapshot snapshot = metrics.snapshot();

		assertEquals(0.0, snapshot.producedPerSecond());
		assertNull(snapshot.apiLatencyP95Millis());
		assertEquals(0, snapshot.apiRequestsLastMinute());
	}

	@Test
	void retainsAnExactApiRequestCountWhenLatencySamplesAreCapped() {
		MonitoringMetricsService metrics = new MonitoringMetricsService(() -> 0);
		for (int request = 0; request < 9_000; request++) {
			metrics.recordApiLatency(TimeUnit.MILLISECONDS.toNanos(10));
		}

		MonitoringMetricsService.RateSnapshot snapshot = metrics.snapshot();

		assertEquals(9_000, snapshot.apiRequestsLastMinute());
		assertEquals(10.0, snapshot.apiLatencyP95Millis(), 0.0001);
	}

}
