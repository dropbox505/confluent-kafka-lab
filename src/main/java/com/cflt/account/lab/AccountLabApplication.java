package com.cflt.account.lab;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

import com.cflt.account.lab.config.NotificationChannelProperties;
import com.cflt.account.lab.kafka.KafkaRetryProperties;
import com.cflt.account.lab.kafka.KafkaTopicProperties;

@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties({KafkaRetryProperties.class, KafkaTopicProperties.class, NotificationChannelProperties.class})
public class AccountLabApplication {

	public static void main(String[] args) {
		SpringApplication.run(AccountLabApplication.class, args);
	}

}
