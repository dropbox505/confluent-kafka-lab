package com.cflt.account.lab.kafka.retry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import com.cflt.account.lab.kafka.KafkaRetryProperties;
import com.cflt.account.lab.kafka.retry.KafkaRetryBackoffPolicy;

class KafkaRetryBackoffPolicyTest {

	@Test
	void appliesBoundedExponentialDelayWithJitter() {
		KafkaRetryProperties properties = new KafkaRetryProperties();
		properties.setInitialDelay(Duration.ofMillis(100));
		properties.setMaxDelay(Duration.ofMillis(500));
		KafkaRetryBackoffPolicy policy = new KafkaRetryBackoffPolicy(properties);

		Duration firstAttempt = policy.delayForAttempt(1);
		Duration cappedAttempt = policy.delayForAttempt(10);

		assertThat(firstAttempt).isBetween(Duration.ofMillis(100), Duration.ofMillis(125));
		assertThat(cappedAttempt).isBetween(Duration.ofMillis(500), Duration.ofMillis(500));
	}

	@Test
	void rejectsAttemptNumbersBelowOne() {
		KafkaRetryBackoffPolicy policy = new KafkaRetryBackoffPolicy(new KafkaRetryProperties());

		assertThatIllegalArgumentException().isThrownBy(() -> policy.delayForAttempt(0));
	}

	@Test
	void doublesDelayOnEachIntermediateAttemptUpToMax() {
		KafkaRetryProperties properties = new KafkaRetryProperties();
		properties.setInitialDelay(Duration.ofMillis(100));
		properties.setMaxDelay(Duration.ofMillis(1000));
		KafkaRetryBackoffPolicy policy = new KafkaRetryBackoffPolicy(properties);

		// attempt=2 → base delay 200ms (100*2), jitter ≤ 50ms
		Duration secondAttempt = policy.delayForAttempt(2);
		assertThat(secondAttempt).isBetween(Duration.ofMillis(200), Duration.ofMillis(250));

		// attempt=3 → base delay 400ms (200*2), jitter ≤ 100ms
		Duration thirdAttempt = policy.delayForAttempt(3);
		assertThat(thirdAttempt).isBetween(Duration.ofMillis(400), Duration.ofMillis(500));
	}

	@Test
	void neverExceedsMaxDelayEvenWithJitter() {
		KafkaRetryProperties properties = new KafkaRetryProperties();
		properties.setInitialDelay(Duration.ofMillis(100));
		properties.setMaxDelay(Duration.ofMillis(500));
		KafkaRetryBackoffPolicy policy = new KafkaRetryBackoffPolicy(properties);

		// Run many times to verify jitter never pushes beyond the cap
		for (int i = 0; i < 200; i++) {
			assertThat(policy.delayForAttempt(5)).isLessThanOrEqualTo(Duration.ofMillis(500));
		}
	}

	@Test
	void initialDelayClampedToMaxWhenInitialExceedsMax() {
		KafkaRetryProperties properties = new KafkaRetryProperties();
		properties.setInitialDelay(Duration.ofSeconds(10));
		properties.setMaxDelay(Duration.ofMillis(500));
		KafkaRetryBackoffPolicy policy = new KafkaRetryBackoffPolicy(properties);

		// Initial delay > max: should still be capped
		assertThat(policy.delayForAttempt(1)).isLessThanOrEqualTo(Duration.ofMillis(500));
	}
}
