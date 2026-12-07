package com.cflt.account.lab.kafka.retry;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.cflt.account.lab.kafka.KafkaHeaderJsonCodec;
import com.cflt.account.lab.kafka.KafkaTopicProperties;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
public class KafkaRetryRelay {

	private static final long SEND_TIMEOUT_SECONDS = 130;

	private final KafkaTemplate<String, byte[]> kafkaTemplate;
	private final KafkaHeaderJsonCodec headerCodec;
	private final KafkaTopicProperties topicProperties;

	public KafkaRetryRelay(
			KafkaTemplate<String, byte[]> kafkaTemplate,
			KafkaHeaderJsonCodec headerCodec,
			KafkaTopicProperties topicProperties) {
		this.kafkaTemplate = kafkaTemplate;
		this.headerCodec = headerCodec;
		this.topicProperties = topicProperties;
	}

	@KafkaListener(
			topics = "${spring.kafka.topics.accounts-retry}",
			groupId = "${app.kafka.retry.relay-group-id}",
			containerFactory = "rawKafkaListenerContainerFactory")
	public void relay(ConsumerRecord<String, byte[]> record) {
		String targetTopic = headerCodec.targetTopic(record.headers());
		if (!topicProperties.getAccounts().equals(targetTopic)) {
			throw new IllegalArgumentException("Retry record targets an unexpected topic");
		}
		int targetPartition = headerCodec.targetPartition(record.headers());
		Headers headers = headerCodec.headersForOriginalTopic(record.headers());
		ProducerRecord<String, byte[]> original = new ProducerRecord<>(
				targetTopic,
				targetPartition,
				record.key(),
				record.value(),
				headers);

		try {
			kafkaTemplate.send(original).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
			log.info("Relayed retry event key={} retryCount={} to {}-{}",
					record.key(),
					headerValue(record, "x-retry-count"),
					targetTopic,
					targetPartition);
		} catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("Retry relay was interrupted", ex);
		} catch (ExecutionException | TimeoutException | KafkaException ex) {
			throw new IllegalStateException("Retry record could not be published to the original topic", ex);
		}
	}

	private static String headerValue(ConsumerRecord<String, byte[]> record, String name) {
		var header = record.headers().lastHeader(name);
		return header == null || header.value() == null
				? "unknown"
				: new String(header.value(), java.nio.charset.StandardCharsets.UTF_8);
	}
}
