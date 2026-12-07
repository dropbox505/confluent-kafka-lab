package com.cflt.account.lab.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.api.Test;

class KafkaRetryPropertiesTest {

	@Test
	void suppliesValidRetryDefaultsAndSupportsConfigurationBinding() {
		KafkaRetryProperties properties = new KafkaRetryProperties();

		assertThat(properties.getMaxAttempts()).isEqualTo(3);
		assertThat(properties.getMaxPublishAttempts()).isEqualTo(8);
		assertThat(properties.getBatchSize()).isEqualTo(25);
		assertThat(properties.getInitialDelay()).isEqualTo(Duration.ofSeconds(2));
		assertThat(properties.getMaxDelay()).isEqualTo(Duration.ofMinutes(5));
		assertThat(properties.getSchedulerDelay()).isEqualTo(Duration.ofSeconds(1));
		assertThat(properties.getLeaseDuration()).isEqualTo(Duration.ofMinutes(5));
		assertThat(properties.isDurationConfigurationValid()).isTrue();

		properties.setMaxAttempts(5);
		properties.setMaxPublishAttempts(10);
		properties.setBatchSize(50);
		properties.setInitialDelay(Duration.ofMillis(100));
		properties.setMaxDelay(Duration.ofSeconds(1));
		properties.setSchedulerDelay(Duration.ofMillis(500));
		properties.setLeaseDuration(Duration.ofSeconds(3));
		assertThat(properties.getMaxAttempts()).isEqualTo(5);
		assertThat(properties.getMaxPublishAttempts()).isEqualTo(10);
		assertThat(properties.getBatchSize()).isEqualTo(50);
		assertThat(properties.isDurationConfigurationValid()).isTrue();
	}

	@Test
	void rejectsNullNonPositiveAndInvertedRetryDurations() {
		KafkaRetryProperties properties = new KafkaRetryProperties();
		properties.setMaxDelay(Duration.ofSeconds(1));
		properties.setInitialDelay(Duration.ofSeconds(2));
		assertThat(properties.isDurationConfigurationValid()).isFalse();

		properties.setMaxDelay(Duration.ofSeconds(2));
		properties.setInitialDelay(Duration.ZERO);
		assertThat(properties.isDurationConfigurationValid()).isFalse();

		properties.setInitialDelay(Duration.ofMillis(1));
		properties.setSchedulerDelay(Duration.ZERO);
		assertThat(properties.isDurationConfigurationValid()).isFalse();

		properties.setSchedulerDelay(Duration.ofMillis(1));
		properties.setLeaseDuration(Duration.ofNanos(-1));
		assertThat(properties.isDurationConfigurationValid()).isFalse();

		properties.setLeaseDuration(null);
		assertThat(properties.isDurationConfigurationValid()).isFalse();
	}
}
