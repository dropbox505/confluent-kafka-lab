package com.cflt.account.lab.kafka;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

@ConfigurationProperties(prefix = "app.kafka.retry")
@Validated
public class KafkaRetryProperties {

	@Min(1)
	private int maxAttempts = 3;
	@Min(1)
	private int maxPublishAttempts = 8;
	@Min(1)
	private int batchSize = 25;
	@NotNull
	private Duration initialDelay = Duration.ofSeconds(2);
	@NotNull
	private Duration maxDelay = Duration.ofMinutes(5);
	@NotNull
	private Duration schedulerDelay = Duration.ofSeconds(1);
	@NotNull
	private Duration leaseDuration = Duration.ofMinutes(5);

	@AssertTrue(message = "Retry durations must be positive and max-delay must be >= initial-delay")
	public boolean isDurationConfigurationValid() {
		return isPositive(initialDelay)
				&& isPositive(maxDelay)
				&& maxDelay.compareTo(initialDelay) >= 0
				&& isPositive(schedulerDelay)
				&& isPositive(leaseDuration);
	}

	public int getMaxAttempts() {
		return maxAttempts;
	}

	public void setMaxAttempts(int maxAttempts) {
		this.maxAttempts = maxAttempts;
	}

	public int getMaxPublishAttempts() {
		return maxPublishAttempts;
	}

	public void setMaxPublishAttempts(int maxPublishAttempts) {
		this.maxPublishAttempts = maxPublishAttempts;
	}

	public int getBatchSize() {
		return batchSize;
	}

	public void setBatchSize(int batchSize) {
		this.batchSize = batchSize;
	}

	public Duration getInitialDelay() {
		return initialDelay;
	}

	public void setInitialDelay(Duration initialDelay) {
		this.initialDelay = initialDelay;
	}

	public Duration getMaxDelay() {
		return maxDelay;
	}

	public void setMaxDelay(Duration maxDelay) {
		this.maxDelay = maxDelay;
	}

	public Duration getSchedulerDelay() {
		return schedulerDelay;
	}

	public void setSchedulerDelay(Duration schedulerDelay) {
		this.schedulerDelay = schedulerDelay;
	}

	public Duration getLeaseDuration() {
		return leaseDuration;
	}

	public void setLeaseDuration(Duration leaseDuration) {
		this.leaseDuration = leaseDuration;
	}

	private static boolean isPositive(Duration duration) {
		return duration != null && !duration.isNegative() && !duration.isZero();
	}
}
