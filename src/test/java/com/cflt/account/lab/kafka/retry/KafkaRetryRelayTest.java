package com.cflt.account.lab.kafka.retry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.cflt.account.lab.kafka.KafkaHeaderJsonCodec;
import com.cflt.account.lab.kafka.KafkaTopicProperties;
import com.cflt.account.lab.kafka.retry.KafkaRetryRelay;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class KafkaRetryRelayTest {

	@SuppressWarnings("unchecked")
	private final KafkaTemplate<String, byte[]> template = mock(KafkaTemplate.class);
	private final KafkaHeaderJsonCodec codec = new KafkaHeaderJsonCodec(new ObjectMapper());
	private final KafkaTopicProperties topics = new KafkaTopicProperties();
	private final KafkaRetryRelay relay = new KafkaRetryRelay(template, codec, topics);

	@AfterEach
	void clearInterruptFlag() {
		Thread.interrupted();
	}

	@Test
	void republishesToOriginalPartitionAndRemovesRetryAndDeadLetterHeaders() throws Exception {
		ConsumerRecord<String, byte[]> record = retryRecord(topics.getAccounts(), 3);
		when(template.send(any(ProducerRecord.class))).thenReturn(successfulSend());

		relay.relay(record);

		var captor = org.mockito.ArgumentCaptor.forClass(ProducerRecord.class);
		org.mockito.Mockito.verify(template).send(captor.capture());
		ProducerRecord<String, byte[]> published = captor.getValue();
		assertThat(published.topic()).isEqualTo(topics.getAccounts());
		assertThat(published.partition()).isEqualTo(3);
		assertThat(published.key()).isEqualTo("key");
		assertThat(published.value()).containsExactly(5, 6);
		assertThat(published.headers().lastHeader("eventId")).isNotNull();
		assertThat(published.headers().lastHeader("correlationId")).isNotNull();
		assertThat(published.headers().lastHeader("x-retry-target-topic")).isNull();
		assertThat(published.headers().lastHeader("x-retry-target-partition")).isNull();
		assertThat(published.headers().lastHeader("kafka_dlt-original-topic")).isNull();
	}

	@Test
	void rejectsUnexpectedTopicAndMalformedPartitionMetadata() throws Exception {
		assertThatIllegalArgumentException()
				.isThrownBy(() -> relay.relay(retryRecord("other-topic", 0)))
				.withMessage("Retry record targets an unexpected topic");

		ConsumerRecord<String, byte[]> invalidPartition = retryRecord(topics.getAccounts(), 0);
		invalidPartition.headers().remove("x-retry-target-partition");
		invalidPartition.headers().add(
				"x-retry-target-partition", "not-a-number".getBytes(StandardCharsets.UTF_8));
		assertThatIllegalArgumentException()
				.isThrownBy(() -> relay.relay(invalidPartition))
				.withMessage("Retry record has an invalid target partition");

		ConsumerRecord<String, byte[]> missing = new ConsumerRecord<>(
				topics.getAccountsRetry(), 0, 1L, "key", new byte[] {1});
		assertThatIllegalArgumentException().isThrownBy(() -> relay.relay(missing))
				.withMessageContaining("missing required header");
	}

	@Test
	void wrapsPublishExecutionAndTimeoutFailures() throws Exception {
		when(template.send(any(ProducerRecord.class)))
				.thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker failure")));
		assertThatThrownBy(() -> relay.relay(retryRecord(topics.getAccounts(), 0)))
				.isInstanceOf(IllegalStateException.class)
				.hasMessage("Retry record could not be published to the original topic")
				.hasCauseInstanceOf(ExecutionException.class);

		CompletableFuture<SendResult<String, byte[]>> timedOut = new CompletableFuture<>() {
			@Override
			public SendResult<String, byte[]> get(long timeout, TimeUnit unit) throws TimeoutException {
				throw new TimeoutException("late");
			}
		};
		when(template.send(any(ProducerRecord.class))).thenReturn(timedOut);
		assertThatThrownBy(() -> relay.relay(retryRecord(topics.getAccounts(), 0)))
				.isInstanceOf(IllegalStateException.class)
				.hasCauseInstanceOf(TimeoutException.class);
	}

	@Test
	void restoresInterruptAndWrapsImmediateKafkaFailure() throws Exception {
		CompletableFuture<SendResult<String, byte[]>> interrupted = new CompletableFuture<>() {
			@Override
			public SendResult<String, byte[]> get(long timeout, TimeUnit unit) throws InterruptedException {
				throw new InterruptedException("cancelled");
			}
		};
		when(template.send(any(ProducerRecord.class))).thenReturn(interrupted);
		assertThatThrownBy(() -> relay.relay(retryRecord(topics.getAccounts(), 0)))
				.isInstanceOf(IllegalStateException.class)
				.hasMessage("Retry relay was interrupted");
		assertThat(Thread.currentThread().isInterrupted()).isTrue();
		Thread.interrupted();

		doThrow(new KafkaException("broker unavailable"))
				.when(template).send(any(ProducerRecord.class));
		assertThatThrownBy(() -> relay.relay(retryRecord(topics.getAccounts(), 0)))
				.isInstanceOf(IllegalStateException.class)
				.hasMessage("Retry record could not be published to the original topic");
	}

	private ConsumerRecord<String, byte[]> retryRecord(String targetTopic, int targetPartition) throws Exception {
		Headers headers = codec.decodeForRetry("[]", "event-1", 2, targetTopic, targetPartition);
		RecordHeaders withDeadLetter = new RecordHeaders(headers.toArray());
		withDeadLetter.add("kafka_dlt-original-topic", "accounts-topic.DLT".getBytes(StandardCharsets.UTF_8));
		withDeadLetter.add("correlationId", "corr-1".getBytes(StandardCharsets.UTF_8));
		ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(
				topics.getAccountsRetry(), 0, 42L, "key", new byte[] {5, 6});
		withDeadLetter.forEach(header -> record.headers().add(header));
		return record;
	}

	@SuppressWarnings("unchecked")
	private static CompletableFuture<SendResult<String, byte[]>> successfulSend() {
		return CompletableFuture.completedFuture(mock(SendResult.class));
	}
}
