package com.cflt.account.lab.kafka.retry;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.cflt.account.lab.kafka.KafkaHeaderJsonCodec;
import com.cflt.account.lab.kafka.KafkaRetryProperties;
import com.cflt.account.lab.kafka.KafkaTopicProperties;
import com.cflt.account.lab.kafka.retry.KafkaRetryBackoffPolicy;
import com.cflt.account.lab.kafka.retry.KafkaRetryScheduler;
import com.cflt.account.lab.repository.DlqRetryRecord;
import com.cflt.account.lab.repository.DlqRetryRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class KafkaRetrySchedulerTest {

	private final DlqRetryRepository repository = mock(DlqRetryRepository.class);
	private final KafkaRetryProperties retryProperties = new KafkaRetryProperties();
	private final KafkaRetryBackoffPolicy backoffPolicy = new KafkaRetryBackoffPolicy(retryProperties);
	private final KafkaHeaderJsonCodec headerCodec = new KafkaHeaderJsonCodec(new ObjectMapper());
	@SuppressWarnings("unchecked")
	private final KafkaTemplate<String, byte[]> template = mock(KafkaTemplate.class);
	private final KafkaTopicProperties topics = new KafkaTopicProperties();
	private KafkaRetryScheduler scheduler;

	@BeforeEach
	void setUp() {
		retryProperties.setMaxPublishAttempts(4);
		scheduler = new KafkaRetryScheduler(
				repository, retryProperties, backoffPolicy, headerCodec, template, topics, "instance-1");
	}

	@AfterEach
	void clearInterruptFlag() {
		Thread.interrupted();
	}

	@Test
	void dispatchesDueRetryAndMarksPublishedWithIncrementedRetryCount() throws Exception {
		DlqRetryRecord record = retryRecord(1, 0, 3, 1, encodedHeaders(), "event-1");
		when(repository.claimDue("instance-1", retryProperties.getBatchSize(), retryProperties.getLeaseDuration()))
				.thenReturn(List.of(record));
		when(template.send(any(ProducerRecord.class))).thenReturn(successfulSend());

		scheduler.dispatchDueRetries();

		verify(repository).markPublished(1L, "instance-1", 1);
		var captor = org.mockito.ArgumentCaptor.forClass(ProducerRecord.class);
		verify(template).send(captor.capture());
		ProducerRecord<String, byte[]> retry = captor.getValue();
		org.assertj.core.api.Assertions.assertThat(retry.topic()).isEqualTo(topics.getAccountsRetry());
		org.assertj.core.api.Assertions.assertThat(retry.partition()).isEqualTo(2);
		org.assertj.core.api.Assertions.assertThat(retry.key()).isEqualTo("key-1");
		org.assertj.core.api.Assertions.assertThat(retry.value()).containsExactly(1, 2, 3);
		org.assertj.core.api.Assertions.assertThat(retry.headers().lastHeader("eventId")).isNotNull();
	}

	@Test
	void marksRetryExhaustedForMaxAttemptsAndInvalidStoredMetadata() throws Exception {
		DlqRetryRecord maxed = retryRecord(2, 3, 3, 0, encodedHeaders(), "event-2");
		DlqRetryRecord malformed = retryRecord(3, 0, 3, 0, "{invalid", "event-3");
		when(repository.claimDue(anyString(), anyInt(), any())).thenReturn(List.of(maxed, malformed));

		scheduler.dispatchDueRetries();

		verify(repository).markExhausted(2L, "instance-1", "Maximum retry count exceeded");
		org.mockito.ArgumentCaptor<String> reason = org.mockito.ArgumentCaptor.forClass(String.class);
		verify(repository).markExhausted(org.mockito.ArgumentMatchers.eq(3L), anyString(), reason.capture());
		org.assertj.core.api.Assertions.assertThat(reason.getValue()).startsWith("Stored retry metadata is invalid:");
		verify(template, never()).send(any(ProducerRecord.class));
	}

	@Test
	void recordsKafkaPublishFailureAndSchedulesNextAttempt() throws Exception {
		DlqRetryRecord record = retryRecord(4, 1, 3, 0, encodedHeaders(), "event-4");
		when(repository.claimDue(anyString(), anyInt(), any())).thenReturn(List.of(record));
		when(template.send(any(ProducerRecord.class)))
				.thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker unavailable")));
		when(repository.markPublishFailed(any(Long.class), anyString(), anyString(), any(), anyInt()))
				.thenReturn(false);

		scheduler.dispatchDueRetries();

		verify(repository).markPublishFailed(
				org.mockito.ArgumentMatchers.eq(4L),
				org.mockito.ArgumentMatchers.eq("instance-1"),
				org.mockito.ArgumentMatchers.eq("java.lang.IllegalStateException: broker unavailable"),
				any(),
				org.mockito.ArgumentMatchers.eq(4));
	}

	@Test
	void stopsDispatchingAfterInterruptedPublishAndRestoresInterruptFlag() throws Exception {
		DlqRetryRecord first = retryRecord(5, 0, 3, 1, encodedHeaders(), "event-5");
		DlqRetryRecord second = retryRecord(6, 0, 3, 1, encodedHeaders(), "event-6");
		when(repository.claimDue(anyString(), anyInt(), any())).thenReturn(List.of(first, second));
		CompletableFuture<SendResult<String, byte[]>> interrupted = new CompletableFuture<>() {
			@Override
			public SendResult<String, byte[]> get(long timeout, TimeUnit unit) throws InterruptedException {
				throw new InterruptedException("cancelled");
			}
		};
		when(template.send(any(ProducerRecord.class))).thenReturn(interrupted);
		when(repository.markPublishFailed(any(Long.class), anyString(), anyString(), any(), anyInt()))
				.thenReturn(false);

		scheduler.dispatchDueRetries();

		org.assertj.core.api.Assertions.assertThat(Thread.currentThread().isInterrupted()).isTrue();
		verify(template).send(any(ProducerRecord.class));
		verify(repository, never()).markPublished(any(Long.class), anyString(), anyInt());
	}

	@Test
	void handlesImmediateKafkaExceptionAndEmptyDueList() throws Exception {
		when(repository.claimDue(anyString(), anyInt(), any())).thenReturn(List.of());
		scheduler.dispatchDueRetries();
		verify(template, never()).send(any(ProducerRecord.class));

		DlqRetryRecord record = retryRecord(7, 0, 3, 1, encodedHeaders(), "event-7");
		when(repository.claimDue(anyString(), anyInt(), any())).thenReturn(List.of(record));
		doThrow(new KafkaException("broker unavailable")).when(template).send(any(ProducerRecord.class));
		when(repository.markPublishFailed(any(Long.class), anyString(), anyString(), any(), anyInt()))
				.thenReturn(true);

		scheduler.dispatchDueRetries();
		verify(repository).markPublishFailed(
				org.mockito.ArgumentMatchers.eq(7L), anyString(), anyString(), any(), anyInt());
	}

	private String encodedHeaders() throws Exception {
		return headerCodec.encode(new RecordHeaders()
				.add("correlationId", "corr-1".getBytes(java.nio.charset.StandardCharsets.UTF_8))
				.add("kafka_dlt-original-topic", "accounts-topic.DLT".getBytes(java.nio.charset.StandardCharsets.UTF_8)));
	}

	private static DlqRetryRecord retryRecord(
			long id, int retryCount, int maxRetryCount, int publishAttempt, String headers, String eventId) {
		return new DlqRetryRecord(
				id, eventId, "accounts-topic", 2, 100L, "key-" + id, retryCount, maxRetryCount,
				publishAttempt, new byte[] {1, 2, 3}, headers);
	}

	@SuppressWarnings("unchecked")
	private static CompletableFuture<SendResult<String, byte[]>> successfulSend() {
		return CompletableFuture.completedFuture(mock(SendResult.class));
	}
}
