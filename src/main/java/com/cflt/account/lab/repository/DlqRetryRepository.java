package com.cflt.account.lab.repository;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.Pageable;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class DlqRetryRepository {

	private final JdbcTemplate jdbcTemplate;

	public DlqRetryRepository(JdbcTemplate jdbcTemplate) {
		this.jdbcTemplate = jdbcTemplate;
	}

	public long countUnresolved() {
		Long count = jdbcTemplate.queryForObject(
				"SELECT COUNT(*) FROM kafka_dlq WHERE retry_status <> 'PUBLISHED'",
				Long.class);
		if (count == null) {
			throw new IllegalStateException("DLQ count query returned no result");
		}
		return count;
	}

	public Page<DlqRetrySummary> findUnresolved(Pageable pageable) {
		List<DlqRetrySummary> records = jdbcTemplate.query("""
				SELECT dlq_id, event_id, original_topic, original_partition, original_offset,
				       retry_status, retry_count, max_retry_count, error_type, created_at
				FROM kafka_dlq
				WHERE retry_status <> 'PUBLISHED'
				ORDER BY created_at DESC, dlq_id DESC
				LIMIT ? OFFSET ?
				""",
				(result, rowNumber) -> new DlqRetrySummary(
						result.getLong("dlq_id"),
						result.getString("event_id"),
						result.getString("original_topic"),
						result.getInt("original_partition"),
						result.getLong("original_offset"),
						result.getString("retry_status"),
						result.getInt("retry_count"),
						result.getInt("max_retry_count"),
						result.getString("error_type"),
						result.getTimestamp("created_at").toInstant()),
				pageable.getPageSize(),
				pageable.getOffset());
		return new PageImpl<>(records, pageable, countUnresolved());
	}

	public Optional<DlqRetryDetail> findDetailById(long id) {
		List<DlqRetryDetail> records = jdbcTemplate.query("""
				SELECT dlq_id, event_id, correlation_id, original_topic, original_partition,
				       original_offset, dlt_topic, dlt_partition, dlt_offset, retry_status,
				       retry_count, max_retry_count, publish_attempt, next_retry_time,
				       error_type, created_at, payload, headers::text
				FROM kafka_dlq
				WHERE dlq_id = ?
				""",
				(result, rowNumber) -> {
					var nextRetryTime = result.getTimestamp("next_retry_time");
					return new DlqRetryDetail(
							result.getLong("dlq_id"),
							result.getString("event_id"),
							result.getString("correlation_id"),
							result.getString("original_topic"),
							result.getInt("original_partition"),
							result.getLong("original_offset"),
							result.getString("dlt_topic"),
							result.getInt("dlt_partition"),
							result.getLong("dlt_offset"),
							result.getString("retry_status"),
							result.getInt("retry_count"),
							result.getInt("max_retry_count"),
							result.getInt("publish_attempt"),
							nextRetryTime == null ? null : nextRetryTime.toInstant(),
							result.getString("error_type"),
							result.getTimestamp("created_at").toInstant(),
							result.getBytes("payload"),
							result.getString("headers"));
				},
				id);
		return records.stream().findFirst();
	}

	@Transactional
	public List<DlqRetryRecord> claimDue(String owner, int limit, Duration leaseDuration) {
		return jdbcTemplate.query("""
				WITH candidates AS (
				    SELECT dlq_id
				    FROM kafka_dlq
				    WHERE (retry_status = 'READY' AND next_retry_time <= now())
				       OR (retry_status = 'IN_FLIGHT' AND lease_until < now())
				    ORDER BY COALESCE(next_retry_time, lease_until), dlq_id
				    FOR UPDATE SKIP LOCKED
				    LIMIT ?
				)
				UPDATE kafka_dlq AS d
				SET retry_status = 'IN_FLIGHT',
				    lease_owner = ?,
				    lease_until = now() + (? * INTERVAL '1 millisecond'),
				    publish_attempt = d.publish_attempt + 1,
				    updated_at = now(),
				    version = d.version + 1
				FROM candidates AS c
				WHERE d.dlq_id = c.dlq_id
				RETURNING d.dlq_id, d.event_id, d.original_topic, d.original_partition,
				          d.original_offset, d.original_key, d.retry_count,
				          d.max_retry_count, d.publish_attempt, d.payload, d.headers::text
				""",
				(result, rowNumber) -> new DlqRetryRecord(
						result.getLong("dlq_id"),
						result.getString("event_id"),
						result.getString("original_topic"),
						result.getInt("original_partition"),
						result.getLong("original_offset"),
						result.getString("original_key"),
						result.getInt("retry_count"),
						result.getInt("max_retry_count"),
						result.getInt("publish_attempt"),
						result.getBytes("payload"),
						result.getString("headers")),
				limit,
				owner,
				leaseDuration.toMillis());
	}

	@Transactional
	public void markPublished(long id, String owner, int retryCount) {
		int updated = jdbcTemplate.update("""
				UPDATE kafka_dlq
				SET retry_status = 'PUBLISHED',
				    retry_count = ?,
				    lease_owner = NULL,
				    lease_until = NULL,
				    processed_at = now(),
				    updated_at = now(),
				    version = version + 1
				WHERE dlq_id = ? AND retry_status = 'IN_FLIGHT' AND lease_owner = ?
				""",
				retryCount, id, owner);
		requireOneRow(updated, id);
	}

	@Transactional
	public boolean markPublishFailed(long id, String owner, String error, Instant nextAttemptAt, int maxAttempts) {
		OffsetDateTime nextAttemptAtUtc = nextAttemptAt.atOffset(ZoneOffset.UTC);
		int updated = jdbcTemplate.update("""
				UPDATE kafka_dlq
				SET retry_status = CASE WHEN publish_attempt >= ? THEN 'EXHAUSTED' ELSE 'READY' END,
				    next_retry_time = CASE WHEN publish_attempt >= ? THEN NULL ELSE ? END,
				    error_message = LEFT(?, 2048),
				    lease_owner = NULL,
				    lease_until = NULL,
				    processed_at = CASE WHEN publish_attempt >= ? THEN now() ELSE processed_at END,
				    updated_at = now(),
				    version = version + 1
				WHERE dlq_id = ? AND retry_status = 'IN_FLIGHT' AND lease_owner = ?
				""",
				maxAttempts,
				maxAttempts,
				nextAttemptAtUtc,
				error,
				maxAttempts,
				id,
				owner);
		requireOneRow(updated, id);
		return publishAttemptExhausted(id);
	}

	@Transactional
	public void markExhausted(long id, String owner, String reason) {
		int updated = jdbcTemplate.update("""
				UPDATE kafka_dlq
				SET retry_status = 'EXHAUSTED',
				    error_message = LEFT(?, 2048),
				    lease_owner = NULL,
				    lease_until = NULL,
				    processed_at = now(),
				    updated_at = now(),
				    version = version + 1
				WHERE dlq_id = ? AND retry_status = 'IN_FLIGHT' AND lease_owner = ?
				""",
				reason, id, owner);
		requireOneRow(updated, id);
	}

	private boolean publishAttemptExhausted(long id) {
		Boolean exhausted = jdbcTemplate.queryForObject(
				"SELECT retry_status = 'EXHAUSTED' FROM kafka_dlq WHERE dlq_id = ?",
				Boolean.class,
				id);
		return Boolean.TRUE.equals(exhausted);
	}

	private static void requireOneRow(int updated, long id) {
		if (updated != 1) {
			throw new IllegalStateException("DLQ retry lease was lost before updating record " + id);
		}
	}

	public record DlqRetrySummary(
			long id,
			String eventId,
			String originalTopic,
			int originalPartition,
			long originalOffset,
			String status,
			int retryCount,
			int maxRetryCount,
			String errorType,
			Instant createdAt) {
	}

	public record DlqRetryDetail(
			long id,
			String eventId,
			String correlationId,
			String originalTopic,
			int originalPartition,
			long originalOffset,
			String dltTopic,
			int dltPartition,
			long dltOffset,
			String status,
			int retryCount,
			int maxRetryCount,
			int publishAttempt,
			Instant nextRetryTime,
			String errorType,
			Instant createdAt,
			byte[] payload,
			String headersJson) {
	}
}
