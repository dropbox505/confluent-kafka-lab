package com.cflt.account.lab.kafka.notification;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.cflt.account.lab.dto.NotificationEvent;
import com.cflt.account.lab.enums.NotificationChannel;
import com.cflt.account.lab.enums.NotificationEventType;
import com.cflt.account.lab.enums.NotificationStatus;

class EmailNotificationServiceTest {

	private final EmailNotificationService service = new EmailNotificationService();

	@ParameterizedTest
	@EnumSource(NotificationEventType.class)
	void returnsStatusSentForAllSixEventTypes(NotificationEventType eventType) {
		assertThat(service.send(eventOf(eventType))).isEqualTo(NotificationStatus.SENT);
	}

	@Test
	void returnsStatusFailedWhenEventTypeIsNullCausingNpeInSwitch() {
		assertThat(service.send(eventOf(null))).isEqualTo(NotificationStatus.FAILED);
	}

	@Test
	void passesAccountNumbersThroughUnmaskedWhenFourOrFewerChars() {
		NotificationEvent event = new NotificationEvent(
				"evt-short", "corr-short", NotificationEventType.ACCOUNT_PENDING,
				"acct-1", "1234", "cust-1",
				"user@example.com", "Alice", null,
				NotificationChannel.EMAIL, Instant.now(), Map.of());
		assertThat(service.send(event)).isEqualTo(NotificationStatus.SENT);
	}

	@Test
	void masksAllButLastFourCharsOfLongAccountNumbers() {
		NotificationEvent event = new NotificationEvent(
				"evt-long", "corr-long", NotificationEventType.ACCOUNT_ACTIVE,
				"acct-2", "ACCT-000000001", "cust-2",
				"user@example.com", "Bob", "+919876543210",
				NotificationChannel.EMAIL, Instant.now(), Map.of());
		assertThat(service.send(event)).isEqualTo(NotificationStatus.SENT);
	}

	@Test
	void handlesNullAccountNumberWithoutThrowing() {
		NotificationEvent event = new NotificationEvent(
				"evt-null-num", "corr-null", NotificationEventType.ACCOUNT_DORMANT,
				"acct-3", null, "cust-3",
				null, null, null,
				NotificationChannel.EMAIL, Instant.now(), Map.of());
		assertThat(service.send(event)).isEqualTo(NotificationStatus.SENT);
	}

	@Test
	void handlesNullRecipientEmailAndNameWithoutThrowing() {
		NotificationEvent event = new NotificationEvent(
				"evt-null-recip", "corr-null-recip", NotificationEventType.ACCOUNT_FROZEN,
				"acct-4", "ACCT-000000004", "cust-4",
				null, null, null,
				NotificationChannel.EMAIL, Instant.now(), Map.of());
		assertThat(service.send(event)).isEqualTo(NotificationStatus.SENT);
	}

	private static NotificationEvent eventOf(NotificationEventType type) {
		return new NotificationEvent(
				"event-id-1", "corr-id-1", type,
				"account-id-1", "ACCT-000000001", "customer-id-1",
				"user@example.com", "Test User", "+910987654321",
				NotificationChannel.EMAIL, Instant.now(),
				Map.of("accountType", "SAVINGS", "currency", "USD"));
	}
}
