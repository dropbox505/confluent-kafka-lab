package com.cflt.account.lab.config;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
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
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

import com.cflt.account.lab.dto.AccountDto;
import com.cflt.account.lab.kafka.KafkaTopicProperties;

@Configuration
public class KafkaConsumerConfig {

	@Bean
	public ProducerFactory<String, Object> accountDltProducerFactory(KafkaProperties kafkaProperties) {
		Map<String, Object> properties = new HashMap<>(KafkaConfigBuilder.of(kafkaProperties).producer().build());
		Map<Class<?>, Serializer<?>> valueSerializers = new LinkedHashMap<>();
		valueSerializers.put(byte[].class, new ByteArraySerializer());
		valueSerializers.put(AccountDto.class, new JacksonJsonSerializer<>());

		return new DefaultKafkaProducerFactory<>(
				properties,
				new StringSerializer(),
				new DelegatingByTypeSerializer(valueSerializers, true));
	}

	@Bean
	public KafkaTemplate<String, Object> accountDltKafkaTemplate(
			@Qualifier("accountDltProducerFactory") ProducerFactory<String, Object> producerFactory) {
		return new KafkaTemplate<>(producerFactory);
	}

	@Bean
	public ConsumerFactory<String, AccountDto> accountsConsumerFactory(KafkaProperties kafkaProperties) {
		Map<String, Object> props = new HashMap<>(KafkaConfigBuilder.of(kafkaProperties).consumer().build());
		props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class.getName());
		props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JacksonJsonDeserializer.class.getName());
		props.put(JacksonJsonDeserializer.VALUE_DEFAULT_TYPE, AccountDto.class.getName());
		props.put(JacksonJsonDeserializer.TRUSTED_PACKAGES, "com.cflt.account.lab.dto");
		props.put(JacksonJsonDeserializer.USE_TYPE_INFO_HEADERS, false);
		return new DefaultKafkaConsumerFactory<>(props);
	}

	@Bean
	public ConcurrentKafkaListenerContainerFactory<String, AccountDto> accountsKafkaListenerContainerFactory(
			@Qualifier("accountsConsumerFactory") ConsumerFactory<String, AccountDto> accountsConsumerFactory,
			@Qualifier("accountConsumerErrorHandler") CommonErrorHandler errorHandler) {
		ConcurrentKafkaListenerContainerFactory<String, AccountDto> factory =
				new ConcurrentKafkaListenerContainerFactory<>();
		factory.setConsumerFactory(accountsConsumerFactory);
		factory.setCommonErrorHandler(errorHandler);
		factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
		return factory;
	}

	@Bean
	public CommonErrorHandler accountConsumerErrorHandler(
			@Qualifier("accountDltKafkaTemplate") KafkaTemplate<String, Object> dltKafkaTemplate,
			KafkaTopicProperties topicProperties) {
		DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
				dltKafkaTemplate,
				(record, exception) -> new TopicPartition(topicProperties.getAccountsDlt(), record.partition()));
		recoverer.setFailIfSendResultIsError(true);
		recoverer.setLogRecoveryRecord(false);

		ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(3);
		backOff.setInitialInterval(1_000L);
		backOff.setMultiplier(2.0);
		backOff.setMaxInterval(8_000L);
		backOff.setJitter(250L);
		DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);
		errorHandler.addNotRetryableExceptions(
				jakarta.validation.ConstraintViolationException.class,
				IllegalArgumentException.class);
		return errorHandler;
	}
}
