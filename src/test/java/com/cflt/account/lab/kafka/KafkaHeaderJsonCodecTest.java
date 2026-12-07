package com.cflt.account.lab.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.nio.charset.StandardCharsets;

import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;

class KafkaHeaderJsonCodecTest {

	private final KafkaHeaderJsonCodec codec = new KafkaHeaderJsonCodec(new ObjectMapper());

	@Test
	void preservesApplicationHeadersAndReplacesRetryMetadata() throws Exception {
		Headers original = new RecordHeaders()
				.add("eventId", "event-123".getBytes(StandardCharsets.UTF_8))
				.add("correlationId", "corr-456".getBytes(StandardCharsets.UTF_8))
				.add("x-retry-count", "old".getBytes(StandardCharsets.UTF_8))
				.add("kafka_dlt-original-topic", "accounts-topic".getBytes(StandardCharsets.UTF_8));

		Headers retry = codec.decodeForRetry(codec.encode(original), "event-123", 2, "accounts-topic", 1);

		assertThat(text(retry, "eventId")).isEqualTo("event-123");
		assertThat(text(retry, "correlationId")).isEqualTo("corr-456");
		assertThat(text(retry, "x-retry-count")).isEqualTo("2");
		assertThat(text(retry, "x-retry-target-topic")).isEqualTo("accounts-topic");
		assertThat(text(retry, "x-retry-target-partition")).isEqualTo("1");
		assertThat(retry.lastHeader("kafka_dlt-original-topic")).isNull();
	}

	@Test
	void encodeHandlesNullHeaderValue() throws Exception {
		Headers withNull = new RecordHeaders();
		withNull.add("key-with-null", (byte[]) null);
		withNull.add("normal", "value".getBytes(StandardCharsets.UTF_8));

		String encoded = codec.encode(withNull);
		Headers decoded = codec.decodeForRetry(encoded, "event-1", 1, "accounts-topic", 0);

		// null-value headers are carried through without modification
		assertThat(decoded.lastHeader("key-with-null").value()).isNull();
		assertThat(text(decoded, "normal")).isEqualTo("value");
	}

	@Test
	void headersForOriginalTopicRemovesRoutingAndDeadLetterHeaders() throws Exception {
		Headers incoming = new RecordHeaders()
				.add("eventId", "event-1".getBytes(StandardCharsets.UTF_8))
				.add("correlationId", "corr-1".getBytes(StandardCharsets.UTF_8))
				.add("x-retry-target-topic", "accounts-topic".getBytes(StandardCharsets.UTF_8))
				.add("x-retry-target-partition", "2".getBytes(StandardCharsets.UTF_8))
				.add("kafka_dlt-original-topic", "accounts-topic.DLT".getBytes(StandardCharsets.UTF_8))
				.add("kafka_dlt-original-offset", "5".getBytes(StandardCharsets.UTF_8));

		Headers cleaned = codec.headersForOriginalTopic(incoming);

		assertThat(text(cleaned, "eventId")).isEqualTo("event-1");
		assertThat(text(cleaned, "correlationId")).isEqualTo("corr-1");
		assertThat(cleaned.lastHeader("x-retry-target-topic")).isNull();
		assertThat(cleaned.lastHeader("x-retry-target-partition")).isNull();
		assertThat(cleaned.lastHeader("kafka_dlt-original-topic")).isNull();
		assertThat(cleaned.lastHeader("kafka_dlt-original-offset")).isNull();
	}

	@Test
	void targetTopicAndPartitionExtractFromHeaders() throws Exception {
		Headers headers = codec.decodeForRetry("[]", "e-1", 3, "accounts-topic", 7);

		assertThat(codec.targetTopic(headers)).isEqualTo("accounts-topic");
		assertThat(codec.targetPartition(headers)).isEqualTo(7);
	}

	@Test
	void throwsWhenRequiredHeaderIsMissing() {
		Headers empty = new RecordHeaders();

		assertThatIllegalArgumentException()
				.isThrownBy(() -> codec.targetTopic(empty))
				.withMessageContaining("x-retry-target-topic");

		assertThatIllegalArgumentException()
				.isThrownBy(() -> codec.targetPartition(empty))
				.withMessageContaining("x-retry-target-partition");
	}

	@Test
	void throwsWhenPartitionHeaderIsNotANumber() throws Exception {
		Headers headers = codec.decodeForRetry("[]", "e-1", 1, "accounts-topic", 2);
		headers.remove("x-retry-target-partition");
		headers.add("x-retry-target-partition", "not-a-number".getBytes(StandardCharsets.UTF_8));

		assertThatIllegalArgumentException()
				.isThrownBy(() -> codec.targetPartition(headers))
				.withMessage("Retry record has an invalid target partition");
	}

	@Test
	void emptyHeadersRoundtrip() throws Exception {
		Headers empty = new RecordHeaders();
		Headers decoded = codec.decodeForRetry(codec.encode(empty), "e-1", 1, "topic", 0);

		assertThat(text(decoded, "eventId")).isEqualTo("e-1");
		assertThat(text(decoded, "x-retry-count")).isEqualTo("1");
	}

	private static String text(Headers headers, String name) {
		return new String(headers.lastHeader(name).value(), StandardCharsets.UTF_8);
	}
}
