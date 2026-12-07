package com.cflt.account.lab.kafka;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.header.Header;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

@Component
public class KafkaHeaderJsonCodec {

	private static final String RETRY_COUNT_HEADER = "x-retry-count";
	private static final String TARGET_TOPIC_HEADER = "x-retry-target-topic";
	private static final String TARGET_PARTITION_HEADER = "x-retry-target-partition";
	private static final TypeReference<List<HeaderValue>> HEADER_LIST = new TypeReference<>() {
	};

	private final ObjectMapper objectMapper;

	public KafkaHeaderJsonCodec(ObjectMapper objectMapper) {
		this.objectMapper = objectMapper;
	}

	public String encode(Headers headers) throws IOException {
		List<HeaderValue> values = new ArrayList<>();
		headers.forEach(header -> values.add(new HeaderValue(
				header.key(),
				header.value() == null ? null : Base64.getEncoder().encodeToString(header.value()))));
		return objectMapper.writeValueAsString(values);
	}

	public Headers decodeForRetry(
			String encodedHeaders,
			String eventId,
			int retryCount,
			String targetTopic,
			int targetPartition)
			throws IOException {
		List<HeaderValue> values = objectMapper.readValue(encodedHeaders, HEADER_LIST);
		RecordHeaders headers = new RecordHeaders();
		for (HeaderValue value : values) {
			if (isDeadLetterHeader(value.name())
					|| TARGET_TOPIC_HEADER.equals(value.name())
					|| TARGET_PARTITION_HEADER.equals(value.name())
					|| RETRY_COUNT_HEADER.equals(value.name())
					|| "eventId".equals(value.name())) {
				continue;
			}
			headers.add(
					value.name(),
					value.value() == null ? null : Base64.getDecoder().decode(value.value()));
		}
		headers.add("eventId", eventId.getBytes(java.nio.charset.StandardCharsets.UTF_8));
		headers.add(RETRY_COUNT_HEADER, Integer.toString(retryCount).getBytes(java.nio.charset.StandardCharsets.UTF_8));
		headers.add(TARGET_TOPIC_HEADER, targetTopic.getBytes(java.nio.charset.StandardCharsets.UTF_8));
		headers.add(TARGET_PARTITION_HEADER,
				Integer.toString(targetPartition).getBytes(java.nio.charset.StandardCharsets.UTF_8));
		return headers;
	}

	public Headers headersForOriginalTopic(Headers incoming) {
		RecordHeaders headers = new RecordHeaders(incoming.toArray());
		headers.remove(TARGET_TOPIC_HEADER);
		headers.remove(TARGET_PARTITION_HEADER);
		for (Header header : incoming) {
			if (isDeadLetterHeader(header.key())) {
				headers.remove(header.key());
			}
		}
		return headers;
	}

	public String targetTopic(Headers headers) {
		return requiredTextHeader(headers, TARGET_TOPIC_HEADER);
	}

	public int targetPartition(Headers headers) {
		String value = requiredTextHeader(headers, TARGET_PARTITION_HEADER);
		try {
			return Integer.parseInt(value);
		} catch (NumberFormatException ex) {
			throw new IllegalArgumentException("Retry record has an invalid target partition", ex);
		}
	}

	private static String requiredTextHeader(Headers headers, String name) {
		Header header = headers.lastHeader(name);
		if (header == null || header.value() == null) {
			throw new IllegalArgumentException("Retry record is missing required header " + name);
		}
		return new String(header.value(), java.nio.charset.StandardCharsets.UTF_8);
	}

	private static boolean isDeadLetterHeader(String name) {
		return name.startsWith("kafka_dlt");
	}

	private record HeaderValue(String name, String value) {
	}
}
