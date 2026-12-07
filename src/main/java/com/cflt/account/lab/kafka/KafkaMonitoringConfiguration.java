package com.cflt.account.lab.kafka;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.admin.AdminClient;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class KafkaMonitoringConfiguration {

	@Bean(destroyMethod = "close")
	public AdminClient kafkaMonitoringAdminClient(KafkaProperties kafkaProperties) {
		Map<String, Object> adminProperties = new HashMap<>(
				KafkaConfigBuilder.of(kafkaProperties).admin().build());
		return AdminClient.create(adminProperties);
	}
}
