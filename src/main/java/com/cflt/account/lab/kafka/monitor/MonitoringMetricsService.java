package com.cflt.account.lab.kafka.monitor;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;

import org.springframework.stereotype.Service;

@Service
public class MonitoringMetricsService {

	private static final long WINDOW_NANOS = TimeUnit.SECONDS.toNanos(60);
	private static final int MAX_API_SAMPLES = 8_192;

	private final LongSupplier nanoTime;
	private final long startedAtNanos;
	private final ConcurrentSkipListMap<Long, EventCounts> eventBuckets = new ConcurrentSkipListMap<>();
	private final ConcurrentSkipListMap<Long, LongAdder> apiRequestBuckets = new ConcurrentSkipListMap<>();
	private final AtomicLong lastPrunedSecond = new AtomicLong(Long.MIN_VALUE);
	private final AtomicLong lastPrunedApiSecond = new AtomicLong(Long.MIN_VALUE);
	private final Object apiLatencyLock = new Object();
	private final Deque<ApiSample> apiSamples = new ArrayDeque<>();

	public MonitoringMetricsService() {
		this(System::nanoTime);
	}

	public MonitoringMetricsService(LongSupplier nanoTime) {
		this.nanoTime = nanoTime;
		this.startedAtNanos = nanoTime.getAsLong();
	}

	public void recordProducedEvent() {
		record(EventType.PRODUCED);
	}

	public void recordConsumedEvent() {
		record(EventType.CONSUMED);
	}

	public void recordCommittedTransaction() {
		record(EventType.TRANSACTION);
	}

	public void recordFailedTransaction() {
		record(EventType.TRANSACTION_FAILURE);
	}

	public void recordProducerFailure() {
		record(EventType.PRODUCER_FAILURE);
	}

	public void recordApiLatency(long durationNanos) {
		long recordedAtNanos;
		synchronized (apiLatencyLock) {
			recordedAtNanos = nanoTime.getAsLong();
			pruneApiSamples(recordedAtNanos);
			apiSamples.addLast(new ApiSample(recordedAtNanos, Math.max(0, durationNanos)));
			while (apiSamples.size() > MAX_API_SAMPLES) {
				apiSamples.removeFirst();
			}
		}
		long currentSecond = TimeUnit.NANOSECONDS.toSeconds(recordedAtNanos);
		apiRequestBuckets.computeIfAbsent(currentSecond, ignored -> new LongAdder()).increment();
		if (Math.floorMod(currentSecond, 10) == 0
				&& lastPrunedApiSecond.getAndSet(currentSecond) != currentSecond) {
			pruneApiRequestBuckets(currentSecond);
		}
	}

	public RateSnapshot snapshot() {
		long now = nanoTime.getAsLong();
		long currentSecond = TimeUnit.NANOSECONDS.toSeconds(now);
		pruneEventBuckets(currentSecond);
		pruneApiRequestBuckets(currentSecond);
		double windowSeconds = Math.max(
				1.0,
				Math.min(60.0, (now - startedAtNanos) / (double) TimeUnit.SECONDS.toNanos(1)));
		long produced = 0;
		long consumed = 0;
		long transactions = 0;
		long failedTransactions = 0;
		long producerFailures = 0;
		for (EventCounts counts : eventBuckets.tailMap(currentSecond - 59, true).values()) {
			produced += counts.produced.sum();
			consumed += counts.consumed.sum();
			transactions += counts.transactions.sum();
			failedTransactions += counts.failedTransactions.sum();
			producerFailures += counts.producerFailures.sum();
		}

		Double apiLatencyP95Millis;
		long apiRequestsLastMinute = 0;
		for (LongAdder requests : apiRequestBuckets.tailMap(currentSecond - 59, true).values()) {
			apiRequestsLastMinute += requests.sum();
		}
		synchronized (apiLatencyLock) {
			pruneApiSamples(nanoTime.getAsLong());
			apiLatencyP95Millis = apiSamples.isEmpty() ? null : percentile95ApiLatencyMillis();
		}
		return new RateSnapshot(
				produced / windowSeconds,
				consumed / windowSeconds,
				transactions / windowSeconds,
				failedTransactions,
				consumed == 0 ? null : transactions * 100.0 / consumed,
				(produced + producerFailures + consumed) == 0
						? null
						: (producerFailures + failedTransactions) * 100.0
								/ (produced + producerFailures + consumed),
				apiLatencyP95Millis,
				apiRequestsLastMinute);
	}

	private void record(EventType type) {
		long now = nanoTime.getAsLong();
		long currentSecond = TimeUnit.NANOSECONDS.toSeconds(now);
		EventCounts counts = eventBuckets.computeIfAbsent(currentSecond, ignored -> new EventCounts());
		switch (type) {
			case PRODUCED -> counts.produced.increment();
			case CONSUMED -> counts.consumed.increment();
			case TRANSACTION -> counts.transactions.increment();
			case TRANSACTION_FAILURE -> counts.failedTransactions.increment();
			case PRODUCER_FAILURE -> counts.producerFailures.increment();
		}
		if (Math.floorMod(currentSecond, 10) == 0
				&& lastPrunedSecond.getAndSet(currentSecond) != currentSecond) {
			pruneEventBuckets(currentSecond);
		}
	}

	private void pruneEventBuckets(long currentSecond) {
		eventBuckets.headMap(currentSecond - 59, false).clear();
	}

	private void pruneApiRequestBuckets(long currentSecond) {
		apiRequestBuckets.headMap(currentSecond - 59, false).clear();
	}

	private void pruneApiSamples(long now) {
		long cutoff = now - WINDOW_NANOS;
		while (!apiSamples.isEmpty() && apiSamples.peekFirst().recordedAtNanos() < cutoff) {
			apiSamples.removeFirst();
		}
	}

	private double percentile95ApiLatencyMillis() {
		List<Long> durations = new ArrayList<>(apiSamples.size());
		for (ApiSample sample : apiSamples) {
			durations.add(sample.durationNanos());
		}
		durations.sort(Long::compareTo);
		int percentileIndex = (int) Math.ceil(durations.size() * 0.95) - 1;
		return durations.get(percentileIndex) / 1_000_000.0;
	}

	private record ApiSample(long recordedAtNanos, long durationNanos) {
	}

	private enum EventType {
		PRODUCED,
		CONSUMED,
		TRANSACTION,
		TRANSACTION_FAILURE,
		PRODUCER_FAILURE
	}

	private static final class EventCounts {
		private final LongAdder produced = new LongAdder();
		private final LongAdder consumed = new LongAdder();
		private final LongAdder transactions = new LongAdder();
		private final LongAdder failedTransactions = new LongAdder();
		private final LongAdder producerFailures = new LongAdder();
	}

	public record RateSnapshot(
			double producedPerSecond,
			double consumedPerSecond,
			double transactionTps,
			long failedTransactionsLastMinute,
			Double successRatePercent,
			Double kafkaErrorRatePercent,
			Double apiLatencyP95Millis,
			long apiRequestsLastMinute) {
	}
}
