package com.cflt.account.lab.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;

import com.cflt.account.lab.config.KafkaConsumerConfig;
import com.cflt.account.lab.config.KafkaProducerConfig;
import com.cflt.account.lab.config.KafkaTopicConfig;

class KafkaConfigurationTest {

	private final KafkaProperties kafkaProperties = new KafkaProperties();

	@Test
	void createsAccountAndStringProducerFactoriesAndTemplates() {
		KafkaProducerConfig config = new KafkaProducerConfig();
		var accountFactory = config.acctProducerFactory(kafkaProperties);
		var stringFactory = config.kafkaStringProducerFactory(kafkaProperties);

		assertThat(accountFactory).isInstanceOf(DefaultKafkaProducerFactory.class);
		assertThat(accountFactory.getConfigurationProperties())
				.containsEntry(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		assertThat(config.acctKafkaTemplate(accountFactory)).isNotNull();
		assertThat(stringFactory.getConfigurationProperties())
				.containsEntry(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
				.containsEntry(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		assertThat(config.kafkaStringTemplate(stringFactory)).isNotNull();
	}

	@Test
	void configuresAccountDltProducerAndNonRetryableConsumerErrors() {
		KafkaConsumerConfig config = new KafkaConsumerConfig();
		var factory = config.accountDltProducerFactory(kafkaProperties);
		assertThat(factory).isNotNull();
		assertThat(config.accountDltKafkaTemplate(factory)).isNotNull();
		assertThat(config.accountConsumerErrorHandler(
				config.accountDltKafkaTemplate(factory), new KafkaTopicProperties())).isNotNull();
	}

	@Test
	void configuresRawByteProducerConsumerAndListenerFactory() {
		RawKafkaConfiguration config = new RawKafkaConfiguration();
		var producerFactory = config.retryProducerFactory(kafkaProperties);
		var consumerFactory = config.rawKafkaConsumerFactory(kafkaProperties);

		assertThat(producerFactory).isNotNull();
		assertThat(config.retryKafkaTemplate(producerFactory)).isNotNull();
		assertThat(consumerFactory).isNotNull();
		var listenerFactory = config.rawKafkaListenerContainerFactory(consumerFactory);
		assertThat(listenerFactory).isNotNull();
	}

	@Test
	void buildsAllTopicsWithConfiguredPartitionAndReplicationSettings() {
		KafkaTopicProperties properties = new KafkaTopicProperties();
		properties.setAccounts("accounts");
		properties.setNotification("notifications");
		properties.setAudit("audit");
		properties.setAccountsDlt("accounts.dlt");
		properties.setAccountsRetry("accounts.retry");
		properties.setPartitions(4);
		properties.setReplicas(2);
		properties.setMinInSyncReplicas(1);
		KafkaTopicConfig config = new KafkaTopicConfig(properties);

		assertTopic(config.accountsTopic(), "accounts", properties);
		assertTopic(config.notificationTopic(), "notifications", properties);
		assertTopic(config.auditTopic(), "audit", properties);
		assertTopic(config.accountsDeadLetterTopic(), "accounts.dlt", properties);
		assertTopic(config.accountRetryTopic(), "accounts.retry", properties);
	}

	private static void assertTopic(NewTopic topic, String name, KafkaTopicProperties properties) {
		assertThat(topic.name()).isEqualTo(name);
		assertThat(topic.numPartitions()).isEqualTo(properties.getPartitions());
		assertThat(topic.replicationFactor()).isEqualTo((short) properties.getReplicas());
		assertThat(topic.configs()).containsEntry(
				org.apache.kafka.common.config.TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG,
				Integer.toString(properties.getMinInSyncReplicas()));
	}
}
