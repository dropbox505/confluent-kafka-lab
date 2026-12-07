package com.cflt.account.lab.kafka.dlq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.cflt.account.lab.kafka.KafkaTopicProperties;
import com.cflt.account.lab.kafka.dlq.KafkaLagMonitor;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class KafkaLagMonitorTest {

	private final AdminClient admin = mock(AdminClient.class);
	private final KafkaTopicProperties topics = new KafkaTopicProperties();
	private final KafkaLagMonitor monitor = new KafkaLagMonitor(admin, topics, "account-consumer");
	private final TopicPartition partition0 = new TopicPartition("accounts-topic", 0);
	private final TopicPartition partition1 = new TopicPartition("accounts-topic", 1);

	@AfterEach
	void clearInterruptFlag() {
		Thread.interrupted();
	}

	@Test
	void sumsNonNegativeLagAcrossEveryAccountPartition() throws Exception {
		givenTopicPartitions(0, 1);
		givenCommittedOffsets(Map.of(
				partition0, new OffsetAndMetadata(5L),
				partition1, new OffsetAndMetadata(20L)));
		ListOffsetsResult offsets = mock(ListOffsetsResult.class);
		ListOffsetsResult.ListOffsetsResultInfo end0 = mock(ListOffsetsResult.ListOffsetsResultInfo.class);
		ListOffsetsResult.ListOffsetsResultInfo end1 = mock(ListOffsetsResult.ListOffsetsResultInfo.class);
		when(end0.offset()).thenReturn(10L);
		when(end1.offset()).thenReturn(15L);
		when(offsets.all()).thenReturn(KafkaFuture.completedFuture(Map.of(partition0, end0, partition1, end1)));
		when(admin.listOffsets(anyMap())).thenReturn(offsets);

		monitor.refresh();

		assertThat(monitor.snapshot().lag()).isEqualTo(5L);
		assertThat(monitor.snapshot().status()).isEqualTo("OK");
		assertThat(monitor.snapshot().updatedAt()).isNotNull();
	}

	@Test
	void reportsMissingAndIncompleteCommittedOffsets() throws Exception {
		givenTopicPartitions(0, 1);
		givenCommittedOffsets(Map.of());
		monitor.refresh();
		assertThat(monitor.snapshot().status()).isEqualTo("NO_COMMITTED_OFFSETS");
		assertThat(monitor.snapshot().lag()).isNull();

		givenCommittedOffsets(Map.of(partition0, new OffsetAndMetadata(4L)));
		monitor.refresh();
		assertThat(monitor.snapshot().status()).isEqualTo("INCOMPLETE_OFFSETS");
		assertThat(monitor.snapshot().lag()).isNull();
	}

	@Test
	void marksMissingTopicPartitionsAndEndOffsetsUnavailable() throws Exception {
		DescribeTopicsResult description = mock(DescribeTopicsResult.class);
		when(admin.describeTopics(List.of(topics.getAccounts()))).thenReturn(description);
		when(description.allTopicNames()).thenReturn(KafkaFuture.completedFuture(Map.of()));
		monitor.refresh();
		assertThat(monitor.snapshot().status()).isEqualTo("UNAVAILABLE");

		givenTopicPartitions(0);
		givenCommittedOffsets(Map.of(partition0, new OffsetAndMetadata(4L)));
		ListOffsetsResult offsets = mock(ListOffsetsResult.class);
		when(offsets.all()).thenReturn(KafkaFuture.completedFuture(Map.of()));
		when(admin.listOffsets(anyMap())).thenReturn(offsets);
		monitor.refresh();
		assertThat(monitor.snapshot().status()).isEqualTo("UNAVAILABLE");
		assertThat(monitor.snapshot().message()).contains("unavailable");
	}

	@Test
	void marksKafkaFailuresUnavailableAndRestoresInterruptStatus() throws Exception {
		DescribeTopicsResult description = mock(DescribeTopicsResult.class);
		KafkaFuture<Map<String, TopicDescription>> failedFuture = mock(KafkaFuture.class);
		when(admin.describeTopics(List.of(topics.getAccounts()))).thenReturn(description);
		when(description.allTopicNames()).thenReturn(failedFuture);
		when(failedFuture.get(5, TimeUnit.SECONDS)).thenThrow(new java.util.concurrent.ExecutionException("offline", null));
		monitor.refresh();
		assertThat(monitor.snapshot().status()).isEqualTo("UNAVAILABLE");

		KafkaFuture<Map<String, TopicDescription>> interruptedFuture = mock(KafkaFuture.class);
		when(description.allTopicNames()).thenReturn(interruptedFuture);
		when(interruptedFuture.get(5, TimeUnit.SECONDS)).thenThrow(new InterruptedException("cancelled"));
		monitor.refresh();
		assertThat(Thread.currentThread().isInterrupted()).isTrue();
		assertThat(monitor.snapshot().status()).isEqualTo("UNAVAILABLE");
	}

	private void givenTopicPartitions(int... partitionIds) throws Exception {
		DescribeTopicsResult description = mock(DescribeTopicsResult.class);
		List<TopicPartitionInfo> partitions = java.util.Arrays.stream(partitionIds)
				.mapToObj(id -> new TopicPartitionInfo(id, new Node(id, "localhost", 9092), List.of(), List.of()))
				.toList();
		TopicDescription topicDescription = new TopicDescription(topics.getAccounts(), false, partitions);
		when(admin.describeTopics(List.of(topics.getAccounts()))).thenReturn(description);
		when(description.allTopicNames())
				.thenReturn(KafkaFuture.completedFuture(Map.of(topics.getAccounts(), topicDescription)));
	}

	private void givenCommittedOffsets(Map<TopicPartition, OffsetAndMetadata> offsets) throws Exception {
		ListConsumerGroupOffsetsResult groupOffsets = mock(ListConsumerGroupOffsetsResult.class);
		when(admin.listConsumerGroupOffsets("account-consumer")).thenReturn(groupOffsets);
		when(groupOffsets.partitionsToOffsetAndMetadata()).thenReturn(KafkaFuture.completedFuture(offsets));
	}
}
