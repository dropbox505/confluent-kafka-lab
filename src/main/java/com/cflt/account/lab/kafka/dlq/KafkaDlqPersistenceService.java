package com.cflt.account.lab.kafka.dlq;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.UUID;
import java.io.IOException;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.cflt.account.lab.kafka.KafkaHeaderJsonCodec;
import com.cflt.account.lab.kafka.KafkaRetryProperties;
import com.cflt.account.lab.kafka.retry.KafkaRetryBackoffPolicy;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
public class KafkaDlqPersistenceService {

	private final JdbcTemplate jdbcTemplate;
	private final KafkaHeaderJsonCodec headerCodec;
	private final KafkaRetryProperties retryProperties;
	private final KafkaRetryBackoffPolicy backoffPolicy;

	public KafkaDlqPersistenceService(
			JdbcTemplate jdbcTemplate,
			KafkaHeaderJsonCodec headerCodec,
			KafkaRetryProperties retryProperties,
			KafkaRetryBackoffPolicy backoffPolicy) {
		this.jdbcTemplate = jdbcTemplate;
		this.headerCodec = headerCodec;
		this.retryProperties = retryProperties;
		this.backoffPolicy = backoffPolicy;
	}

	@Transactional
	public void persist(ConsumerRecord<String, byte[]> record) {
		String originalTopic = headerString(record, KafkaHeaders.DLT_ORIGINAL_TOPIC);
		Integer originalPartition = intHeader(record, KafkaHeaders.DLT_ORIGINAL_PARTITION);
		Long originalOffset = longHeader(record, KafkaHeaders.DLT_ORIGINAL_OFFSET);
		boolean invalidMetadata = originalTopic == null || originalTopic.isBlank()
				|| originalPartition == null || originalOffset == null;
		if (invalidMetadata) {
			originalTopic = record.topic();
			originalPartition = record.partition();
			originalOffset = record.offset();
		}

		String eventId = headerString(record, "eventId");
		if (!isUuid(eventId)) {
			String sourceIdentity = originalTopic + ":" + originalPartition + ":" + originalOffset;
			eventId = UUID.nameUUIDFromBytes(sourceIdentity.getBytes(StandardCharsets.UTF_8)).toString();
		}
		String correlationId = headerString(record, "correlationId");
		if (correlationId == null || correlationId.isBlank()) {
			correlationId = eventId;
		} else if (correlationId.length() > 128) {
			correlationId = correlationId.substring(0, 128);
		}

		int retryCount;
		try {
			retryCount = retryCount(record);
		} catch (IllegalArgumentException ex) {
			invalidMetadata = true;
			retryCount = 0;
		}
		int maxRetryCount = retryProperties.getMaxAttempts();
		boolean exhausted = retryCount >= maxRetryCount;
		String status = invalidMetadata ? "QUARANTINED" : exhausted ? "EXHAUSTED" : "READY";
		OffsetDateTime now = OffsetDateTime.now(ZoneOffset.UTC);
		OffsetDateTime nextRetryTime = "READY".equals(status)
				? now.plus(backoffPolicy.delayForAttempt(retryCount + 1))
				: null;
		byte[] payload = record.value() == null ? new byte[0] : record.value();
		String headers;
		try {
			headers = headerCodec.encode(record.headers());
		} catch (IOException ex) {
			throw new IllegalStateException("Unable to serialize Kafka DLT headers", ex);
		}

		int inserted = jdbcTemplate.update("""
				INSERT INTO kafka_dlq (
				    event_id, correlation_id, original_topic, original_partition, original_offset,
				    original_key, dlt_topic, dlt_partition, dlt_offset, retry_count,
				    max_retry_count, retry_status, next_retry_time, error_type, error_message,
				    payload, payload_hash, headers, created_at, updated_at
				) VALUES (
				    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS jsonb), ?, ?
				)
				ON CONFLICT (dlt_topic, dlt_partition, dlt_offset) DO NOTHING
				""",
				eventId,
				correlationId,
				originalTopic,
				originalPartition,
				originalOffset,
				record.key(),
				record.topic(),
				record.partition(),
				record.offset(),
				retryCount,
				maxRetryCount,
				status,
				nextRetryTime,
				invalidMetadata ? "InvalidDltMetadata" : headerString(record, KafkaHeaders.DLT_EXCEPTION_FQCN),
				truncate(invalidMetadata
						? "Missing or invalid DLT source metadata; original DLT record coordinates retained"
						: headerString(record, KafkaHeaders.DLT_EXCEPTION_MESSAGE), 2048),
				payload,
				sha256(payload),
				headers,
				now,
				now);

		if (inserted == 1) {
			log.warn(
					"Persisted DLT record eventId={} source={}-{}@{} dlt={}-{}@{} retryCount={} status={}",
					eventId,
					originalTopic,
					originalPartition,
					originalOffset,
					record.topic(),
					record.partition(),
					record.offset(),
					retryCount,
					status);
		} else {
			log.info("Ignored duplicate DLT delivery topic={} partition={} offset={}",
					record.topic(), record.partition(), record.offset());
		}
	}

	private static int retryCount(ConsumerRecord<String, byte[]> record) {
		String value = headerString(record, "x-retry-count");
		if (value == null || value.isBlank()) {
			return 0;
		}
		try {
			int count = Integer.parseInt(value);
			if (count < 0) {
				throw new NumberFormatException("negative retry count");
			}
			return count;
		} catch (NumberFormatException ex) {
			throw new IllegalArgumentException("DLT record has an invalid retry count header", ex);
		}
	}

	private static Integer intHeader(ConsumerRecord<String, byte[]> record, String name) {
		byte[] value = headerBytes(record, name);
		if (value == null) {
			return null;
		}
		if (value.length == Integer.BYTES) {
			return ByteBuffer.wrap(value).getInt();
		}
		try {
			return Integer.parseInt(new String(value, StandardCharsets.UTF_8));
		} catch (NumberFormatException ex) {
			return null;
		}
	}

	private static Long longHeader(ConsumerRecord<String, byte[]> record, String name) {
		byte[] value = headerBytes(record, name);
		if (value == null) {
			return null;
		}
		if (value.length == Long.BYTES) {
			return ByteBuffer.wrap(value).getLong();
		}
		try {
			return Long.parseLong(new String(value, StandardCharsets.UTF_8));
		} catch (NumberFormatException ex) {
			return null;
		}
	}

	private static byte[] headerBytes(ConsumerRecord<String, byte[]> record, String name) {
		Header header = record.headers().lastHeader(name);
		return header == null ? null : header.value();
	}

	private static String headerString(ConsumerRecord<String, byte[]> record, String name) {
		Header header = record.headers().lastHeader(name);
		return header == null || header.value() == null
				? null
				: new String(header.value(), StandardCharsets.UTF_8);
	}

	private static String truncate(String value, int maxLength) {
		return value == null || value.length() <= maxLength ? value : value.substring(0, maxLength);
	}

	private static boolean isUuid(String value) {
		if (value == null || value.length() > 128) {
			return false;
		}
		try {
			UUID.fromString(value);
			return true;
		} catch (IllegalArgumentException ex) {
			return false;
		}
	}

	private static String sha256(byte[] payload) {
		try {
			return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(payload));
		} catch (NoSuchAlgorithmException ex) {
			throw new IllegalStateException("SHA-256 is unavailable", ex);
		}
	}
}
