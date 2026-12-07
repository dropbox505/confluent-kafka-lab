package com.cflt.account.lab.kafka;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class RawKafkaConfiguration {

	@Bean
	public ProducerFactory<String, byte[]> retryProducerFactory(KafkaProperties kafkaProperties) {
		Map<String, Object> properties = new HashMap<>(KafkaConfigBuilder.of(kafkaProperties).producer().build());
		return new DefaultKafkaProducerFactory<>(
				properties,
				new StringSerializer(),
				new ByteArraySerializer());
	}

	@Bean
	public KafkaTemplate<String, byte[]> retryKafkaTemplate(
			@Qualifier("retryProducerFactory") ProducerFactory<String, byte[]> producerFactory) {
		return new KafkaTemplate<>(producerFactory);
	}

	@Bean
	public ConsumerFactory<String, byte[]> rawKafkaConsumerFactory(KafkaProperties kafkaProperties) {
		Map<String, Object> properties = new HashMap<>(KafkaConfigBuilder.of(kafkaProperties).consumer().build());
		properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
		return new DefaultKafkaConsumerFactory<>(
				properties,
				new StringDeserializer(),
				new ByteArrayDeserializer());
	}

	@Bean
	public ConcurrentKafkaListenerContainerFactory<String, byte[]> rawKafkaListenerContainerFactory(
			@Qualifier("rawKafkaConsumerFactory") ConsumerFactory<String, byte[]> consumerFactory) {
		ConcurrentKafkaListenerContainerFactory<String, byte[]> factory =
				new ConcurrentKafkaListenerContainerFactory<>();
		factory.setConsumerFactory(consumerFactory);
		factory.setCommonErrorHandler(
				new DefaultErrorHandler(new FixedBackOff(1_000L, FixedBackOff.UNLIMITED_ATTEMPTS)));
		factory.setConcurrency(3);
		return factory;
	}
}
