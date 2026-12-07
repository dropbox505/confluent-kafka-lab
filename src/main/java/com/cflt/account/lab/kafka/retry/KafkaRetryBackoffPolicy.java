package com.cflt.account.lab.kafka.retry;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

import org.springframework.stereotype.Component;

import com.cflt.account.lab.kafka.KafkaRetryProperties;

@Component
public class KafkaRetryBackoffPolicy {

	private final KafkaRetryProperties properties;

	public KafkaRetryBackoffPolicy(KafkaRetryProperties properties) {
		this.properties = properties;
	}

	public Duration delayForAttempt(int attempt) {
		if (attempt < 1) {
			throw new IllegalArgumentException("attempt must be at least one");
		}

		long maxDelay = properties.getMaxDelay().toMillis();
		long delay = Math.min(properties.getInitialDelay().toMillis(), maxDelay);
		for (int i = 1; i < attempt && delay < maxDelay; i++) {
			delay = delay > maxDelay / 2 ? maxDelay : delay * 2;
		}

		long jitterBound = Math.max(1, delay / 4);
		long jitter = ThreadLocalRandom.current().nextLong(jitterBound + 1);
		return Duration.ofMillis(Math.min(maxDelay, delay + jitter));
	}
}
