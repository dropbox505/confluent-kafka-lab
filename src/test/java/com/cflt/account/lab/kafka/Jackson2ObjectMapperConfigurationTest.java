package com.cflt.account.lab.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.jackson2.autoconfigure.Jackson2AutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import com.fasterxml.jackson.databind.ObjectMapper;

class Jackson2ObjectMapperConfigurationTest {

	private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
			.withConfiguration(AutoConfigurations.of(Jackson2AutoConfiguration.class))
			.withUserConfiguration(KafkaHeaderJsonCodec.class);

	@Test
	void autoConfiguresObjectMapperForKafkaHeaderJsonCodec() {
		contextRunner.run(context -> {
			assertThat(context).hasSingleBean(ObjectMapper.class);
			assertThat(context).hasSingleBean(KafkaHeaderJsonCodec.class);
		});
	}
}
