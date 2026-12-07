package com.cflt.account.lab;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class KafkaRetryPipelineIntegrationTest {

	@Container
	static final KafkaContainer KAFKA = new KafkaContainer(
			DockerImageName.parse("apache/kafka:4.0.0"));

	@Container
	static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

	@Autowired
	private KafkaTemplate<String, byte[]> retryKafkaTemplate;

	@Autowired
	private JdbcTemplate jdbcTemplate;

	@DynamicPropertySource
	static void configureServices(DynamicPropertyRegistry registry) {
		registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
		registry.add("spring.kafka.properties.security.protocol", () -> "PLAINTEXT");
		registry.add("spring.kafka.properties.sasl.jaas.config", () -> "");
		registry.add("management.server.port", () -> "-1");
		registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
		registry.add("spring.datasource.username", POSTGRES::getUsername);
		registry.add("spring.datasource.password", POSTGRES::getPassword);
		registry.add("spring.kafka.topics.accounts", () -> "accounts-topic");
		registry.add("spring.kafka.topics.accounts-dlt", () -> "accounts-topic.DLT");
		registry.add("spring.kafka.topics.accounts-retry", () -> "accounts-topic.retry");
		registry.add("spring.kafka.topics.notification", () -> "notification-topic");
		registry.add("spring.kafka.topics.audit", () -> "audit-topic");
		registry.add("spring.kafka.topics.partitions", () -> "1");
		registry.add("spring.kafka.topics.replicas", () -> "1");
		registry.add("spring.kafka.topics.min-in-sync-replicas", () -> "1");
		registry.add("spring.kafka.listener.concurrency", () -> "1");
		registry.add("app.kafka.retry.max-attempts", () -> "2");
		registry.add("app.kafka.retry.max-publish-attempts", () -> "3");
		registry.add("app.kafka.retry.initial-delay", () -> "100ms");
		registry.add("app.kafka.retry.max-delay", () -> "1s");
		registry.add("app.kafka.retry.batch-size", () -> "5");
		registry.add("app.kafka.retry.scheduler-delay", () -> "100");
		registry.add("app.kafka.retry.lease-duration", () -> "5s");
	}

	@Test
	void persistsDeadLetterAndStopsAfterMaximumRetryCount() throws Exception {
		String eventId = UUID.randomUUID().toString();
		ProducerRecord<String, byte[]> invalidJson = new ProducerRecord<>(
				"accounts-topic",
				0,
				"account-123",
				"{invalid-json".getBytes(StandardCharsets.UTF_8));
		invalidJson.headers().add("eventId", eventId.getBytes(StandardCharsets.UTF_8));
		invalidJson.headers().add("correlationId", "correlation-123".getBytes(StandardCharsets.UTF_8));

		retryKafkaTemplate.send(invalidJson).get(10, TimeUnit.SECONDS);

		await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
			String status = jdbcTemplate.queryForObject(
					"SELECT retry_status FROM kafka_dlq WHERE event_id = ? ORDER BY dlq_id DESC LIMIT 1",
					String.class,
					eventId);
			Integer retryCount = jdbcTemplate.queryForObject(
					"SELECT retry_count FROM kafka_dlq WHERE event_id = ? ORDER BY dlq_id DESC LIMIT 1",
					Integer.class,
					eventId);
			assertThat(status).isEqualTo("EXHAUSTED");
			assertThat(retryCount).isEqualTo(2);
		});

		Integer persistedAttempts = jdbcTemplate.queryForObject(
				"SELECT COUNT(*) FROM kafka_dlq WHERE event_id = ?",
				Integer.class,
				eventId);
		assertThat(persistedAttempts).isEqualTo(3);
	}
}
