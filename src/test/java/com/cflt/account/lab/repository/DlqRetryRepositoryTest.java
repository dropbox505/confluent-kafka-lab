package com.cflt.account.lab.repository;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

@ExtendWith(MockitoExtension.class)
class DlqRetryRepositoryTest {

	@Mock
	private JdbcTemplate jdbcTemplate;

	@Test
	void bindsRetryTimeAsUtcOffsetDateTime() {
		Instant nextAttemptAt = Instant.parse("2026-12-04T12:00:00Z");
		when(jdbcTemplate.update(anyString(), any(Object[].class))).thenReturn(1);
		when(jdbcTemplate.queryForObject(anyString(), eq(Boolean.class), eq(42L))).thenReturn(true);
		DlqRetryRepository repository = new DlqRetryRepository(jdbcTemplate);

		boolean exhausted = repository.markPublishFailed(42L, "instance-1", "send failed", nextAttemptAt, 3);

		ArgumentCaptor<Object[]> arguments = ArgumentCaptor.forClass(Object[].class);
		verify(jdbcTemplate).update(anyString(), arguments.capture());
		assertThat(arguments.getValue()[2])
				.isEqualTo(OffsetDateTime.ofInstant(nextAttemptAt, ZoneOffset.UTC));
		assertThat(exhausted).isTrue();
	}

	@Test
	void listsUnresolvedRecordsWithRequestedPagination() {
		DlqRetryRepository.DlqRetrySummary record = new DlqRetryRepository.DlqRetrySummary(
				9L,
				"event-9",
				"accounts-topic",
				1,
				42L,
				"READY",
				1,
				3,
				"IllegalArgumentException",
				Instant.parse("2026-12-05T10:00:00Z"));
		when(jdbcTemplate.query(
				anyString(),
				org.mockito.ArgumentMatchers.<RowMapper<DlqRetryRepository.DlqRetrySummary>>any(),
				any(Object[].class)))
				.thenReturn(List.of(record));
		when(jdbcTemplate.queryForObject(anyString(), eq(Long.class))).thenReturn(25L);
		DlqRetryRepository repository = new DlqRetryRepository(jdbcTemplate);

		Page<DlqRetryRepository.DlqRetrySummary> result =
				repository.findUnresolved(PageRequest.of(1, 10));

		assertThat(result.getContent()).containsExactly(record);
		assertThat(result.getTotalElements()).isEqualTo(25);
		assertThat(result.getNumber()).isEqualTo(1);
		ArgumentCaptor<Object[]> arguments = ArgumentCaptor.forClass(Object[].class);
		verify(jdbcTemplate).query(
				anyString(),
				org.mockito.ArgumentMatchers.<RowMapper<DlqRetryRepository.DlqRetrySummary>>any(),
				arguments.capture());
		assertThat(arguments.getValue()).containsExactly(10, 10L);
	}

	@Test
	void markPublishedUpdatesStatusAndClearsLease() {
		DlqRetryRepository repository = new DlqRetryRepository(jdbcTemplate);
		when(jdbcTemplate.update(anyString(), any(Object[].class))).thenReturn(1);

		repository.markPublished(77L, "node-1", 2);

		ArgumentCaptor<Object[]> arguments = ArgumentCaptor.forClass(Object[].class);
		verify(jdbcTemplate).update(anyString(), arguments.capture());
		Object[] values = arguments.getValue();
		assertThat(values[0]).isEqualTo(2);  // retryCount
		assertThat(values[1]).isEqualTo(77L); // id
		assertThat(values[2]).isEqualTo("node-1"); // owner
	}

	@Test
	void markPublishedThrowsWhenLeaseLost() {
		DlqRetryRepository repository = new DlqRetryRepository(jdbcTemplate);
		when(jdbcTemplate.update(anyString(), any(Object[].class))).thenReturn(0);

		org.assertj.core.api.Assertions.assertThatThrownBy(() -> repository.markPublished(99L, "node-1", 1))
				.isInstanceOf(IllegalStateException.class)
				.hasMessageContaining("99");
	}

	@Test
	void markExhaustedWritesReasonAndClearsLease() {
		DlqRetryRepository repository = new DlqRetryRepository(jdbcTemplate);
		when(jdbcTemplate.update(anyString(), any(Object[].class))).thenReturn(1);

		repository.markExhausted(55L, "node-2", "poison pill message");

		ArgumentCaptor<Object[]> arguments = ArgumentCaptor.forClass(Object[].class);
		verify(jdbcTemplate).update(anyString(), arguments.capture());
		Object[] values = arguments.getValue();
		assertThat(values[0]).isEqualTo("poison pill message"); // reason
		assertThat(values[1]).isEqualTo(55L);  // id
		assertThat(values[2]).isEqualTo("node-2"); // owner
	}

	@Test
	void markExhaustedThrowsWhenLeaseLost() {
		DlqRetryRepository repository = new DlqRetryRepository(jdbcTemplate);
		when(jdbcTemplate.update(anyString(), any(Object[].class))).thenReturn(0);

		org.assertj.core.api.Assertions.assertThatThrownBy(
				() -> repository.markExhausted(55L, "node-2", "reason"))
				.isInstanceOf(IllegalStateException.class)
				.hasMessageContaining("55");
	}

	@Test
	void countUnresolvedReturnsQueryResult() {
		DlqRetryRepository repository = new DlqRetryRepository(jdbcTemplate);
		when(jdbcTemplate.queryForObject(anyString(), eq(Long.class))).thenReturn(7L);

		assertThat(repository.countUnresolved()).isEqualTo(7L);
	}

	@Test
	void countUnresolvedThrowsWhenQueryReturnsNull() {
		DlqRetryRepository repository = new DlqRetryRepository(jdbcTemplate);
		when(jdbcTemplate.queryForObject(anyString(), eq(Long.class))).thenReturn(null);

		org.assertj.core.api.Assertions.assertThatThrownBy(repository::countUnresolved)
				.isInstanceOf(IllegalStateException.class)
				.hasMessageContaining("DLQ count query returned no result");
	}
}
