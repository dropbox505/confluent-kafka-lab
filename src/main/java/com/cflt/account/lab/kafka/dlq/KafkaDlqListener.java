package com.cflt.account.lab.kafka.dlq;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.LongSupplier;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
public class KafkaDlqListener {

	private static final String LISTENER_ID = "accountsDltPersistence";
	private static final long MAX_RETRY_WINDOW_NANOS = Duration.ofMinutes(2).toNanos();

	private final KafkaDlqPersistenceService persistenceService;
	private final KafkaListenerEndpointRegistry endpointRegistry;
	private final LongSupplier nanoTime;
	private final ConcurrentMap<RecordPosition, Long> firstFailureTimes = new ConcurrentHashMap<>();

	@Autowired
	public KafkaDlqListener(
			KafkaDlqPersistenceService persistenceService,
			KafkaListenerEndpointRegistry endpointRegistry) {
		this(persistenceService, endpointRegistry, System::nanoTime);
	}

	public KafkaDlqListener(
			KafkaDlqPersistenceService persistenceService,
			KafkaListenerEndpointRegistry endpointRegistry,
			LongSupplier nanoTime) {
		this.persistenceService = persistenceService;
		this.endpointRegistry = endpointRegistry;
		this.nanoTime = nanoTime;
	}

	@KafkaListener(
			id = LISTENER_ID,
			topics = "${spring.kafka.topics.accounts-dlt}",
			groupId = "${app.kafka.dlt.group-id}",
			containerFactory = "rawKafkaListenerContainerFactory")
	public void persist(ConsumerRecord<String, byte[]> record) {
		RecordPosition position = new RecordPosition(record.topic(), record.partition(), record.offset());
		try {
			persistenceService.persist(record);
			firstFailureTimes.remove(position);
		} catch (RuntimeException ex) {
			long firstFailure = firstFailureTimes.computeIfAbsent(position, ignored -> nanoTime.getAsLong());
			if (nanoTime.getAsLong() - firstFailure >= MAX_RETRY_WINDOW_NANOS) {
				MessageListenerContainer container = endpointRegistry.getListenerContainer(LISTENER_ID);
				if (container == null) {
					throw new IllegalStateException("DLT persistence listener container is unavailable", ex);
				}
				container.pausePartition(new TopicPartition(record.topic(), record.partition()));
				log.error(
						"Paused DLT persistence partition topic={} partition={} at offset={} after the 2-minute retry window; offset remains uncommitted",
						record.topic(),
						record.partition(),
						record.offset(),
						ex);
			}
			throw ex;
		}
	}

	private record RecordPosition(String topic, int partition, long offset) {
	}
}
