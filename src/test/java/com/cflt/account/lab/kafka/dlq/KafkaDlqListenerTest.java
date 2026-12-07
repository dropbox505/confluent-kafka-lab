package com.cflt.account.lab.kafka.dlq;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

import com.cflt.account.lab.kafka.dlq.KafkaDlqListener;
import com.cflt.account.lab.kafka.dlq.KafkaDlqPersistenceService;

@ExtendWith(MockitoExtension.class)
class KafkaDlqListenerTest {

	@Mock
	private KafkaDlqPersistenceService persistenceService;

	@Mock
	private KafkaListenerEndpointRegistry endpointRegistry;

	@Mock
	private MessageListenerContainer listenerContainer;

	@Test
	void pausesOnlyTheFailedRecordPartitionAfterTwoMinutes() {
		AtomicLong currentNanos = new AtomicLong();
		ConsumerRecord<String, byte[]> record =
				new ConsumerRecord<>("accounts-topic.DLT", 1, 0L, "key", new byte[] { 1 });
		RuntimeException persistenceFailure = new IllegalStateException("Database unavailable");
		KafkaDlqListener listener = new KafkaDlqListener(
				persistenceService,
				endpointRegistry,
				currentNanos::get);
		doThrow(persistenceFailure).when(persistenceService).persist(record);
		when(endpointRegistry.getListenerContainer("accountsDltPersistence")).thenReturn(listenerContainer);

		assertThatThrownBy(() -> listener.persist(record)).isSameAs(persistenceFailure);
		verify(listenerContainer, org.mockito.Mockito.never())
				.pausePartition(new TopicPartition("accounts-topic.DLT", 1));

		currentNanos.set(Duration.ofMinutes(2).toNanos());
		assertThatThrownBy(() -> listener.persist(record)).isSameAs(persistenceFailure);
		verify(listenerContainer).pausePartition(new TopicPartition("accounts-topic.DLT", 1));
	}

	@Test
	void throwsIllegalStateWhenContainerIsUnavailableAfterRetryWindow() {
		AtomicLong currentNanos = new AtomicLong(0L);
		ConsumerRecord<String, byte[]> record =
				new ConsumerRecord<>("accounts-topic.DLT", 0, 1L, "key", new byte[] { 2 });
		RuntimeException persistenceFailure = new RuntimeException("DB down");
		KafkaDlqListener listener = new KafkaDlqListener(
				persistenceService,
				endpointRegistry,
				currentNanos::get);
		doThrow(persistenceFailure).when(persistenceService).persist(record);

		// First failure at t=0 — records the start time, too early to pause
		assertThatThrownBy(() -> listener.persist(record)).isSameAs(persistenceFailure);

		// Advance past the 2-minute window, container is null
		currentNanos.set(Duration.ofMinutes(2).toNanos());
		when(endpointRegistry.getListenerContainer("accountsDltPersistence")).thenReturn(null);

		assertThatThrownBy(() -> listener.persist(record))
				.isInstanceOf(IllegalStateException.class)
				.hasMessageContaining("DLT persistence listener container is unavailable")
				.hasCause(persistenceFailure);
	}

	@Test
	void successfulPersistClearsFirstFailureTimeForPartition() {
		AtomicLong currentNanos = new AtomicLong();
		ConsumerRecord<String, byte[]> record =
				new ConsumerRecord<>("accounts-topic.DLT", 2, 5L, "key", new byte[] { 3 });
		RuntimeException failure = new RuntimeException("transient error");
		KafkaDlqListener listener = new KafkaDlqListener(
				persistenceService,
				endpointRegistry,
				currentNanos::get);

		doThrow(failure).doNothing().when(persistenceService).persist(record);

		assertThatThrownBy(() -> listener.persist(record)).isSameAs(failure);

		// Should succeed now — clears the tracked failure time
		listener.persist(record);

		// Advance past 2 minutes; next failure re-starts window (no pause yet since freshly set)
		currentNanos.set(Duration.ofMinutes(3).toNanos());
		doThrow(failure).when(persistenceService).persist(record);
		assertThatThrownBy(() -> listener.persist(record)).isSameAs(failure);
		// firstFailure was just established at 3min and nanoTime is still 3min → no pause
		verify(listenerContainer, org.mockito.Mockito.never())
				.pausePartition(new TopicPartition("accounts-topic.DLT", 2));
	}
}
