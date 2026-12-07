package com.cflt.account.lab.kafka.dlq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.support.KafkaHeaders;

import com.cflt.account.lab.kafka.KafkaHeaderJsonCodec;
import com.cflt.account.lab.kafka.KafkaRetryProperties;
import com.cflt.account.lab.kafka.dlq.KafkaDlqPersistenceService;
import com.cflt.account.lab.kafka.retry.KafkaRetryBackoffPolicy;
import com.fasterxml.jackson.databind.ObjectMapper;

@ExtendWith(MockitoExtension.class)
class KafkaDlqPersistenceServiceTest {

	@Mock
	private JdbcTemplate jdbcTemplate;

	@Test
	void persistsRawPayloadAndOriginalKafkaCoordinates() {
		KafkaRetryProperties properties = new KafkaRetryProperties();
		KafkaDlqPersistenceService service = new KafkaDlqPersistenceService(
				jdbcTemplate,
				new KafkaHeaderJsonCodec(new ObjectMapper()),
				properties,
				new KafkaRetryBackoffPolicy(properties));
		String eventId = UUID.randomUUID().toString();
		byte[] payload = new byte[] { 0, 1, 2, 3 };
		ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(
				"accounts-topic.DLT", 2, 45L, "account-key", payload);
		record.headers()
				.add(KafkaHeaders.DLT_ORIGINAL_TOPIC, "accounts-topic".getBytes(StandardCharsets.UTF_8))
				.add(KafkaHeaders.DLT_ORIGINAL_PARTITION, ByteBuffer.allocate(Integer.BYTES).putInt(1).array())
				.add(KafkaHeaders.DLT_ORIGINAL_OFFSET, ByteBuffer.allocate(Long.BYTES).putLong(123L).array())
				.add("eventId", eventId.getBytes(StandardCharsets.UTF_8))
				.add("correlationId", "correlation-1".getBytes(StandardCharsets.UTF_8))
				.add("x-retry-count", "1".getBytes(StandardCharsets.UTF_8));
		when(jdbcTemplate.update(anyString(), any(Object[].class))).thenReturn(1);

		service.persist(record);

		ArgumentCaptor<Object[]> arguments = ArgumentCaptor.forClass(Object[].class);
		verify(jdbcTemplate).update(anyString(), arguments.capture());
		Object[] values = arguments.getValue();
		assertThat(values[0]).isEqualTo(eventId);
		assertThat(values[2]).isEqualTo("accounts-topic");
		assertThat(values[3]).isEqualTo(1);
		assertThat(values[4]).isEqualTo(123L);
		assertThat(values[9]).isEqualTo(1);
		assertThat(values[11]).isEqualTo("READY");
		assertThat(values[12]).isInstanceOf(OffsetDateTime.class);
		assertThat(values[18]).isInstanceOf(OffsetDateTime.class);
		assertThat(values[19]).isInstanceOf(OffsetDateTime.class);
		assertThat(values[15]).isEqualTo(payload);
	}

	@Test
	void quarantinesDeadLetterRecordsWithoutOriginalCoordinates() {
		KafkaRetryProperties properties = new KafkaRetryProperties();
		KafkaDlqPersistenceService service = new KafkaDlqPersistenceService(
				jdbcTemplate,
				new KafkaHeaderJsonCodec(new ObjectMapper()),
				properties,
				new KafkaRetryBackoffPolicy(properties));
		ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(
				"accounts-topic.DLT", 0, 7L, "key", new byte[] { 9 });
		when(jdbcTemplate.update(anyString(), any(Object[].class))).thenReturn(1);

		service.persist(record);

		ArgumentCaptor<Object[]> arguments = ArgumentCaptor.forClass(Object[].class);
		verify(jdbcTemplate).update(anyString(), arguments.capture());
		Object[] values = arguments.getValue();
		assertThat(values[2]).isEqualTo("accounts-topic.DLT");
		assertThat(values[3]).isEqualTo(0);
		assertThat(values[4]).isEqualTo(7L);
		assertThat(values[11]).isEqualTo("QUARANTINED");
		assertThat(values[13]).isEqualTo("InvalidDltMetadata");
	}

	@Test
	void ignoresDuplicateDltDeliveryWhenConflictReturnsZero() {
		KafkaRetryProperties properties = new KafkaRetryProperties();
		KafkaDlqPersistenceService service = new KafkaDlqPersistenceService(
				jdbcTemplate,
				new KafkaHeaderJsonCodec(new ObjectMapper()),
				properties,
				new KafkaRetryBackoffPolicy(properties));
		ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(
				"accounts-topic.DLT", 1, 99L, "key", new byte[] { 1 });
		record.headers()
				.add(org.springframework.kafka.support.KafkaHeaders.DLT_ORIGINAL_TOPIC,
						"accounts-topic".getBytes(StandardCharsets.UTF_8))
				.add(org.springframework.kafka.support.KafkaHeaders.DLT_ORIGINAL_PARTITION,
						java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(0).array())
				.add(org.springframework.kafka.support.KafkaHeaders.DLT_ORIGINAL_OFFSET,
						java.nio.ByteBuffer.allocate(Long.BYTES).putLong(10L).array())
				.add("eventId", UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
		when(jdbcTemplate.update(anyString(), any(Object[].class))).thenReturn(0);

		service.persist(record);

		verify(jdbcTemplate).update(anyString(), any(Object[].class));
	}

	@Test
	void marksRecordExhaustedWhenRetryCountReachesMaxAttempts() {
		KafkaRetryProperties properties = new KafkaRetryProperties();
		properties.setMaxAttempts(3);
		KafkaDlqPersistenceService service = new KafkaDlqPersistenceService(
				jdbcTemplate,
				new KafkaHeaderJsonCodec(new ObjectMapper()),
				properties,
				new KafkaRetryBackoffPolicy(properties));
		ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(
				"accounts-topic.DLT", 0, 5L, "key", new byte[] { 2 });
		record.headers()
				.add(org.springframework.kafka.support.KafkaHeaders.DLT_ORIGINAL_TOPIC,
						"accounts-topic".getBytes(StandardCharsets.UTF_8))
				.add(org.springframework.kafka.support.KafkaHeaders.DLT_ORIGINAL_PARTITION,
						java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(0).array())
				.add(org.springframework.kafka.support.KafkaHeaders.DLT_ORIGINAL_OFFSET,
						java.nio.ByteBuffer.allocate(Long.BYTES).putLong(1L).array())
				.add("eventId", UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8))
				.add("x-retry-count", "3".getBytes(StandardCharsets.UTF_8));
		when(jdbcTemplate.update(anyString(), any(Object[].class))).thenReturn(1);

		service.persist(record);

		ArgumentCaptor<Object[]> arguments = ArgumentCaptor.forClass(Object[].class);
		verify(jdbcTemplate).update(anyString(), arguments.capture());
		assertThat(arguments.getValue()[11]).isEqualTo("EXHAUSTED");
		assertThat(arguments.getValue()[12]).isNull();
	}

	@Test
	void usesEmptyByteArrayForNullPayload() {
		KafkaRetryProperties properties = new KafkaRetryProperties();
		KafkaDlqPersistenceService service = new KafkaDlqPersistenceService(
				jdbcTemplate,
				new KafkaHeaderJsonCodec(new ObjectMapper()),
				properties,
				new KafkaRetryBackoffPolicy(properties));
		ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(
				"accounts-topic.DLT", 0, 2L, "key", null);
		record.headers()
				.add(org.springframework.kafka.support.KafkaHeaders.DLT_ORIGINAL_TOPIC,
						"accounts-topic".getBytes(StandardCharsets.UTF_8))
				.add(org.springframework.kafka.support.KafkaHeaders.DLT_ORIGINAL_PARTITION,
						java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(0).array())
				.add(org.springframework.kafka.support.KafkaHeaders.DLT_ORIGINAL_OFFSET,
						java.nio.ByteBuffer.allocate(Long.BYTES).putLong(0L).array());
		when(jdbcTemplate.update(anyString(), any(Object[].class))).thenReturn(1);

		service.persist(record);

		ArgumentCaptor<Object[]> arguments = ArgumentCaptor.forClass(Object[].class);
		verify(jdbcTemplate).update(anyString(), arguments.capture());
		assertThat((byte[]) arguments.getValue()[15]).isEmpty();
	}

	@Test
	void truncatesLongCorrelationIdToOneHundredTwentyEightChars() {
		KafkaRetryProperties properties = new KafkaRetryProperties();
		KafkaDlqPersistenceService service = new KafkaDlqPersistenceService(
				jdbcTemplate,
				new KafkaHeaderJsonCodec(new ObjectMapper()),
				properties,
				new KafkaRetryBackoffPolicy(properties));
		String longId = "x".repeat(300);
		ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(
				"accounts-topic.DLT", 0, 3L, "key", new byte[] { 1 });
		record.headers()
				.add(org.springframework.kafka.support.KafkaHeaders.DLT_ORIGINAL_TOPIC,
						"accounts-topic".getBytes(StandardCharsets.UTF_8))
				.add(org.springframework.kafka.support.KafkaHeaders.DLT_ORIGINAL_PARTITION,
						java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(0).array())
				.add(org.springframework.kafka.support.KafkaHeaders.DLT_ORIGINAL_OFFSET,
						java.nio.ByteBuffer.allocate(Long.BYTES).putLong(0L).array())
				.add("eventId", UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8))
				.add("correlationId", longId.getBytes(StandardCharsets.UTF_8));
		when(jdbcTemplate.update(anyString(), any(Object[].class))).thenReturn(1);

		service.persist(record);

		ArgumentCaptor<Object[]> arguments = ArgumentCaptor.forClass(Object[].class);
		verify(jdbcTemplate).update(anyString(), arguments.capture());
		assertThat(((String) arguments.getValue()[1])).hasSize(128);
	}

	@Test
	void quarantinesRecordWithInvalidNegativeRetryCountHeader() {
		KafkaRetryProperties properties = new KafkaRetryProperties();
		KafkaDlqPersistenceService service = new KafkaDlqPersistenceService(
				jdbcTemplate,
				new KafkaHeaderJsonCodec(new ObjectMapper()),
				properties,
				new KafkaRetryBackoffPolicy(properties));
		ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(
				"accounts-topic.DLT", 0, 4L, "key", new byte[] { 1 });
		record.headers()
				.add(org.springframework.kafka.support.KafkaHeaders.DLT_ORIGINAL_TOPIC,
						"accounts-topic".getBytes(StandardCharsets.UTF_8))
				.add(org.springframework.kafka.support.KafkaHeaders.DLT_ORIGINAL_PARTITION,
						java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(0).array())
				.add(org.springframework.kafka.support.KafkaHeaders.DLT_ORIGINAL_OFFSET,
						java.nio.ByteBuffer.allocate(Long.BYTES).putLong(0L).array())
				.add("eventId", UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8))
				.add("x-retry-count", "-1".getBytes(StandardCharsets.UTF_8));
		when(jdbcTemplate.update(anyString(), any(Object[].class))).thenReturn(1);

		service.persist(record);

		ArgumentCaptor<Object[]> arguments = ArgumentCaptor.forClass(Object[].class);
		verify(jdbcTemplate).update(anyString(), arguments.capture());
		assertThat(arguments.getValue()[11]).isEqualTo("QUARANTINED");
	}
}
