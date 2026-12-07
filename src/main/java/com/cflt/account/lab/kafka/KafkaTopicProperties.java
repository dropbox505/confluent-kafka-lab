package com.cflt.account.lab.kafka;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Min;

/**
 * Type-safe binding of all Kafka topic names from {@code application.yml}.
 *
 * <p>
 * Centralises topic name management to eliminate hardcoded string literals
 * scattered across producer and consumer beans.
 *
 * @author rahul-ghadge
 */
@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "spring.kafka.topics")
public class KafkaTopicProperties {

	@NotBlank
	private String accounts = "accounts-topic";

	@NotBlank
	private String notification = "notification-topic";

	@NotBlank
	private String audit = "audit-topic";

	@NotBlank
	private String accountsDlt = "accounts-topic.DLT";

	@NotBlank
	private String accountsRetry = "accounts-topic.retry";

	@Min(1)
	private int partitions = 3;

	@Min(1)
	private int replicas = 3;

	@Min(1)
	private int minInSyncReplicas = 2;
}
