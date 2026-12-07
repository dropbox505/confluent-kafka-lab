package com.cflt.account.lab.kafka.retry;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.cflt.account.lab.kafka.KafkaHeaderJsonCodec;
import com.cflt.account.lab.kafka.KafkaRetryProperties;
import com.cflt.account.lab.kafka.KafkaTopicProperties;
import com.cflt.account.lab.repository.DlqRetryRecord;
import com.cflt.account.lab.repository.DlqRetryRepository;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
public class KafkaRetryScheduler {

	private static final long SEND_TIMEOUT_SECONDS = 130;

	private final DlqRetryRepository retryRepository;
	private final KafkaRetryProperties retryProperties;
	private final KafkaRetryBackoffPolicy backoffPolicy;
	private final KafkaHeaderJsonCodec headerCodec;
	private final KafkaTemplate<String, byte[]> kafkaTemplate;
	private final KafkaTopicProperties topicProperties;
	private final String instanceId;

	public KafkaRetryScheduler(
			DlqRetryRepository retryRepository,
			KafkaRetryProperties retryProperties,
			KafkaRetryBackoffPolicy backoffPolicy,
			KafkaHeaderJsonCodec headerCodec,
			KafkaTemplate<String, byte[]> kafkaTemplate,
			KafkaTopicProperties topicProperties,
			@Value("${app.kafka.retry.instance-id}") String instanceId) {
		this.retryRepository = retryRepository;
		this.retryProperties = retryProperties;
		this.backoffPolicy = backoffPolicy;
		this.headerCodec = headerCodec;
		this.kafkaTemplate = kafkaTemplate;
		this.topicProperties = topicProperties;
		this.instanceId = instanceId;
	}

	@Scheduled(fixedDelayString = "${app.kafka.retry.scheduler-delay}")
	public void dispatchDueRetries() {
		List<DlqRetryRecord> dueRecords = retryRepository.claimDue(
				instanceId,
				retryProperties.getBatchSize(),
				retryProperties.getLeaseDuration());
		for (DlqRetryRecord record : dueRecords) {
			if (!dispatch(record)) {
				break;
			}
		}
	}

	private boolean dispatch(DlqRetryRecord record) {
		int nextRetryCount = record.retryCount() + 1;
		if (nextRetryCount > record.maxRetryCount()) {
			retryRepository.markExhausted(record.id(), instanceId, "Maximum retry count exceeded");
			return true;
		}

		Headers headers;
		try {
			headers = headerCodec.decodeForRetry(
					record.headersJson(),
					record.eventId(),
					nextRetryCount,
					record.originalTopic(),
					record.originalPartition());
		} catch (java.io.IOException | IllegalArgumentException ex) {
			retryRepository.markExhausted(
					record.id(),
					instanceId,
					"Stored retry metadata is invalid: " + ex.getMessage());
			log.error("Marked DLQ record exhausted because its retry metadata is invalid dlqId={}",
					record.id(), ex);
			return true;
		}

		ProducerRecord<String, byte[]> retry = new ProducerRecord<>(
				topicProperties.getAccountsRetry(),
				record.originalPartition(),
				record.originalKey(),
				record.payload(),
				headers);
		try {
			kafkaTemplate.send(retry).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
			retryRepository.markPublished(record.id(), instanceId, nextRetryCount);
			log.info("Published retry eventId={} attempt={} source={}-{}@{}",
					record.eventId(),
					nextRetryCount,
					record.originalTopic(),
					record.originalPartition(),
					record.originalOffset());
			return true;
		} catch (InterruptedException ex) {
			retryPublishFailed(record, ex);
			Thread.currentThread().interrupt();
			return false;
		} catch (ExecutionException | TimeoutException | KafkaException ex) {
			retryPublishFailed(record, ex);
			return true;
		}
	}

	private void retryPublishFailed(DlqRetryRecord record, Exception exception) {
		int failedPublishAttempt = retryPublishAttempt(record);
		Instant nextAttemptAt = Instant.now().plus(backoffPolicy.delayForAttempt(failedPublishAttempt));
		boolean exhausted = retryRepository.markPublishFailed(
				record.id(),
				instanceId,
				exception.getMessage(),
				nextAttemptAt,
				retryProperties.getMaxPublishAttempts());
		if (exhausted) {
			log.error("Retry publication exhausted dlqId={} publishAttempt={}",
					record.id(), failedPublishAttempt, exception);
		} else {
			log.warn("Retry publication failed dlqId={} publishAttempt={} nextAttemptAt={}",
					record.id(), failedPublishAttempt, nextAttemptAt, exception);
		}
	}

	private int retryPublishAttempt(DlqRetryRecord record) {
		return Math.max(1, record.publishAttempt());
	}
}
