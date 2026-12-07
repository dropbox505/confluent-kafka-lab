package com.cflt.account.lab.config;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

import com.cflt.account.lab.dto.AccountDto;
import com.cflt.account.lab.dto.AuditEvent;
import com.cflt.account.lab.dto.NotificationEvent;

@Configuration
public class KafkaProducerConfig {

	@Bean
	public ProducerFactory<String, AccountDto> acctProducerFactory(KafkaProperties kafkaProperties) {
		Map<String, Object> properties = new HashMap<>(KafkaConfigBuilder.of(kafkaProperties).producer().build());
		properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);
		return new DefaultKafkaProducerFactory<>(properties);
	}

	@Bean
	public KafkaTemplate<String, AccountDto> acctKafkaTemplate(
			@Qualifier("acctProducerFactory") ProducerFactory<String, AccountDto> producerFactory) {
		return new KafkaTemplate<>(producerFactory);
	}

	@Bean
	public ProducerFactory<String, String> kafkaStringProducerFactory(KafkaProperties kafkaProperties) {
		Map<String, Object> properties = new HashMap<>(KafkaConfigBuilder.of(kafkaProperties).producer().build());
		properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		return new DefaultKafkaProducerFactory<>(properties);
	}

	@Bean
	public KafkaTemplate<String, String> kafkaStringTemplate(
			@Qualifier("kafkaStringProducerFactory") ProducerFactory<String, String> producerFactory) {
		return new KafkaTemplate<>(producerFactory);
	}

	@Bean
	public ProducerFactory<String, NotificationEvent> notificationProducerFactory(KafkaProperties kafkaProperties) {
		Map<String, Object> properties = new HashMap<>(KafkaConfigBuilder.of(kafkaProperties).producer().build());
		properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);
		return new DefaultKafkaProducerFactory<>(properties);
	}

	@Bean
	public KafkaTemplate<String, NotificationEvent> notificationKafkaTemplate(
			@Qualifier("notificationProducerFactory") ProducerFactory<String, NotificationEvent> producerFactory) {
		return new KafkaTemplate<>(producerFactory);
	}

	@Bean
	public ProducerFactory<String, AuditEvent> auditProducerFactory(KafkaProperties kafkaProperties) {
		Map<String, Object> properties = new HashMap<>(KafkaConfigBuilder.of(kafkaProperties).producer().build());
		properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);
		return new DefaultKafkaProducerFactory<>(properties);
	}

	@Bean
	public KafkaTemplate<String, AuditEvent> auditKafkaTemplate(
			@Qualifier("auditProducerFactory") ProducerFactory<String, AuditEvent> producerFactory) {
		return new KafkaTemplate<>(producerFactory);
	}
}
