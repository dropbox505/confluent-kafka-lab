package com.cflt.account.lab.kafka.dlq;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.cflt.account.lab.kafka.KafkaTopicProperties;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
public class KafkaLagMonitor {

	private static final long REQUEST_TIMEOUT_SECONDS = 5;

	private final AdminClient adminClient;
	private final KafkaTopicProperties topicProperties;
	private final String consumerGroup;

	private volatile LagSnapshot snapshot = new LagSnapshot(
			null,
			"WAITING",
			"Waiting for the first Kafka offset poll.",
			null);

	public KafkaLagMonitor(
			AdminClient adminClient,
			KafkaTopicProperties topicProperties,
			@Value("${spring.kafka.consumer.group-id}") String consumerGroup) {
		this.adminClient = adminClient;
		this.topicProperties = topicProperties;
		this.consumerGroup = consumerGroup;
	}

	@Scheduled(
			fixedDelayString = "${app.monitoring.kafka-lag-refresh-ms:15000}",
			initialDelayString = "${app.monitoring.kafka-lag-initial-delay-ms:1000}")
	public void refresh() {
		try {
			Map<String, TopicDescription> topicDescriptions = adminClient
					.describeTopics(List.of(topicProperties.getAccounts()))
					.allTopicNames()
					.get(REQUEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);
			TopicDescription topicDescription = topicDescriptions.get(topicProperties.getAccounts());
			if (topicDescription == null || topicDescription.partitions().isEmpty()) {
				throw new IllegalStateException("Kafka did not return account topic partitions");
			}
			Set<TopicPartition> topicPartitions = topicDescription.partitions().stream()
					.map(partition -> new TopicPartition(topicProperties.getAccounts(), partition.partition()))
					.collect(Collectors.toSet());

			Map<TopicPartition, OffsetAndMetadata> groupOffsets = adminClient
					.listConsumerGroupOffsets(consumerGroup)
					.partitionsToOffsetAndMetadata()
					.get(REQUEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);

			Map<TopicPartition, OffsetAndMetadata> topicOffsets = new HashMap<>();
			groupOffsets.forEach((partition, offset) -> {
				if (topicPartitions.contains(partition)) {
					topicOffsets.put(partition, offset);
				}
			});
			if (topicOffsets.isEmpty()) {
				snapshot = new LagSnapshot(
						null,
						"NO_COMMITTED_OFFSETS",
						"No committed offsets are available for the account consumer group.",
						Instant.now());
				return;
			}
			if (topicOffsets.size() != topicPartitions.size()) {
				snapshot = new LagSnapshot(
						null,
						"INCOMPLETE_OFFSETS",
						"Consumer lag is unavailable until every account-topic partition has a committed offset.",
						Instant.now());
				return;
			}

			Map<TopicPartition, OffsetSpec> endOffsetRequests = new HashMap<>();
			topicOffsets.keySet().forEach(partition -> endOffsetRequests.put(partition, OffsetSpec.latest()));
			Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsets = adminClient
					.listOffsets(endOffsetRequests)
					.all()
					.get(REQUEST_TIMEOUT_SECONDS, TimeUnit.SECONDS);

			long lag = 0;
			for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : topicOffsets.entrySet()) {
				ListOffsetsResult.ListOffsetsResultInfo endOffset = endOffsets.get(entry.getKey());
				if (endOffset == null) {
					throw new IllegalStateException("Kafka did not return an end offset for a committed partition");
				}
				lag += Math.max(0, endOffset.offset() - entry.getValue().offset());
			}

			snapshot = new LagSnapshot(
					lag,
					"OK",
					"Committed offsets compared with the latest account-topic offsets.",
					Instant.now());
		} catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
			markUnavailable("Kafka lag polling was interrupted.");
		} catch (ExecutionException | TimeoutException | KafkaException | IllegalStateException ex) {
			markUnavailable("Kafka consumer lag is unavailable; check broker connectivity and group offsets.");
			log.warn("Kafka consumer lag poll failed: {}", ex.getClass().getSimpleName());
		}
	}

	private void markUnavailable(String message) {
		snapshot = new LagSnapshot(null, "UNAVAILABLE", message, Instant.now());
	}

	public LagSnapshot snapshot() {
		return snapshot;
	}

	public record LagSnapshot(Long lag, String status, String message, Instant updatedAt) {
	}
}
