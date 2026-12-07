package com.cflt.account.lab;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class DevelopmentProfileConfigurationTest {

	@Test
	void loadsLocalDevelopmentOverridesWithoutProductionCredentials() {
		new ApplicationContextRunner()
				.withInitializer(new ConfigDataApplicationContextInitializer())
				.withPropertyValues("spring.profiles.active=dev")
				.run(context -> {
					assertThat(context).hasNotFailed();
					assertThat(context.getEnvironment().getProperty("spring.datasource.url"))
							.isEqualTo("jdbc:postgresql://localhost:5432/accounts");
					assertThat(context.getEnvironment().getProperty("spring.datasource.password")).isEmpty();
					assertThat(context.getEnvironment().getProperty("spring.kafka.bootstrap-servers"))
							.isEqualTo("localhost:9092");
					assertThat(context.getEnvironment().getProperty("spring.kafka.properties.security.protocol"))
							.isEqualTo("PLAINTEXT");
					assertThat(context.getEnvironment().getProperty("spring.kafka.properties.sasl.jaas.config"))
							.isEmpty();
					assertThat(context.getEnvironment().getProperty("spring.kafka.topics.accounts"))
							.isEqualTo("accounts-topic-dev");
					assertThat(context.getEnvironment().getProperty("spring.kafka.topics.accounts-dlt"))
							.isEqualTo("accounts-topic-dev.DLT");
					assertThat(context.getEnvironment().getProperty("spring.kafka.topics.accounts-retry"))
							.isEqualTo("accounts-topic-dev.retry");
					assertThat(context.getEnvironment().getProperty("spring.kafka.topics.notification"))
							.isEqualTo("notification-topic-dev");
					assertThat(context.getEnvironment().getProperty("spring.kafka.topics.audit"))
							.isEqualTo("audit-topic-dev");
					assertThat(context.getEnvironment().getProperty("spring.kafka.topics.partitions")).isEqualTo("1");
					assertThat(context.getEnvironment().getProperty("spring.kafka.topics.replicas")).isEqualTo("1");
					assertThat(context.getEnvironment().getProperty("spring.kafka.topics.min-in-sync-replicas"))
							.isEqualTo("1");
					assertThat(context.getEnvironment().getProperty("spring.kafka.consumer.group-id"))
							.isEqualTo("accounts-group-dev");
					assertThat(context.getEnvironment().getProperty("spring.kafka.consumer.key-deserializer"))
							.isEqualTo("org.apache.kafka.common.serialization.StringDeserializer");
					assertThat(context.getEnvironment().getProperty("spring.kafka.consumer.value-deserializer"))
							.isEqualTo("org.springframework.kafka.support.serializer.ErrorHandlingDeserializer");
					assertThat(context.getEnvironment().getProperty(
							"spring.kafka.consumer.properties.spring.deserializer.value.delegate.class"))
							.isEqualTo("org.springframework.kafka.support.serializer.JacksonJsonDeserializer");
					assertThat(context.getEnvironment().getProperty(
							"spring.kafka.consumer.properties.spring.json.value.default.type"))
							.isEqualTo("com.cflt.account.lab.dto.AccountDto");
					assertThat(context.getEnvironment().getProperty(
							"spring.kafka.consumer.properties.spring.json.trusted.packages"))
							.isEqualTo("com.cflt.account.lab.dto");
					assertThat(context.getEnvironment().getProperty(
							"spring.kafka.consumer.properties.spring.json.use.type.headers"))
							.isEqualTo("false");
					assertThat(context.getEnvironment().getProperty("spring.kafka.consumer.enable-auto-commit"))
							.isEqualTo("false");
					assertThat(context.getEnvironment().getProperty(
							"spring.kafka.consumer.properties.partition.assignment.strategy"))
							.isEqualTo("org.apache.kafka.clients.consumer.CooperativeStickyAssignor");
					assertThat(context.getEnvironment().getProperty("spring.kafka.consumer.properties.max.poll.records"))
							.isEqualTo("100");
					assertThat(context.getEnvironment().getProperty(
							"spring.kafka.consumer.properties.max.poll.interval.ms"))
							.isEqualTo("300000");
					assertThat(context.getEnvironment().getProperty("spring.kafka.listener.ack-mode"))
							.isEqualTo("record");
					assertThat(context.getEnvironment().getProperty("spring.kafka.listener.concurrency"))
							.isEqualTo("1");
					assertThat(context.getEnvironment().getProperty("spring.kafka.listener.observation-enabled"))
							.isEqualTo("true");
					assertThat(context.getEnvironment().getProperty("spring.kafka.producer.acks")).isEqualTo("all");
					assertThat(context.getEnvironment().getProperty(
							"spring.kafka.producer.properties.enable.idempotence"))
							.isEqualTo("true");
					assertThat(context.getEnvironment().getProperty(
							"spring.kafka.producer.properties.max.in.flight.requests.per.connection"))
							.isEqualTo("5");
					assertThat(context.getEnvironment().getProperty(
							"spring.kafka.producer.properties.delivery.timeout.ms"))
							.isEqualTo("120000");
					assertThat(context.getEnvironment().getProperty(
							"spring.kafka.producer.properties.request.timeout.ms"))
							.isEqualTo("30000");
					assertThat(context.getEnvironment().getProperty("spring.kafka.producer.properties.linger.ms"))
							.isEqualTo("5");
					assertThat(context.getEnvironment().getProperty("spring.kafka.producer.batch-size"))
							.isEqualTo("65536");
					assertThat(context.getEnvironment().getProperty("spring.kafka.producer.compression-type"))
							.isEqualTo("lz4");
					assertThat(context.getEnvironment().getProperty("deadletterqueue.context.headers.enable"))
							.isEqualTo("true");
					assertThat(context.getEnvironment().getProperty("app.kafka.retry.relay-group-id"))
							.isEqualTo("accounts-retry-relay-dev");
					assertThat(context.getEnvironment().getProperty("app.kafka.dlt.group-id"))
							.isEqualTo("accounts-dlt-persistence-dev");
				});
	}
}
