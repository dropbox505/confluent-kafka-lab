package com.cflt.account.lab.kafka.notification;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.cflt.account.lab.dto.NotificationEvent;
import com.cflt.account.lab.enums.NotificationChannel;
import com.cflt.account.lab.enums.NotificationEventType;
import com.cflt.account.lab.enums.NotificationStatus;
import com.cflt.account.lab.kafka.notification.SmsNotificationService;

class SmsNotificationServiceTest {

	private final SmsNotificationService service = new SmsNotificationService();

	@Test
	void returnsSentWhenPhoneNumberIsPresent() {
		NotificationEvent event = smsEvent("ACCT-001", "+1-555-000-0001");

		NotificationStatus result = service.send(event);

		assertThat(result).isEqualTo(NotificationStatus.SENT);
	}

	@Test
	void returnsSkippedWhenPhoneNumberIsNull() {
		NotificationEvent event = smsEvent("ACCT-002", null);

		NotificationStatus result = service.send(event);

		assertThat(result).isEqualTo(NotificationStatus.SKIPPED);
	}

	@Test
	void returnsSkippedWhenPhoneNumberIsBlank() {
		NotificationEvent event = smsEvent("ACCT-003", "   ");

		NotificationStatus result = service.send(event);

		assertThat(result).isEqualTo(NotificationStatus.SKIPPED);
	}

	@Test
	void sendsSmsForEveryNotificationEventType() {
		for (NotificationEventType type : NotificationEventType.values()) {
			NotificationEvent event = new NotificationEvent(
					"evt-" + type.name(), "corr-1", type,
					"acct-id", "ACCT-001", "CUST-001",
					null, "Alice", "+1-555-000-0001",
					NotificationChannel.SMS, Instant.now(), Map.of());

			assertThat(service.send(event))
					.as("Expected SENT for eventType=%s", type)
					.isEqualTo(NotificationStatus.SENT);
		}
	}

	private static NotificationEvent smsEvent(String accountNumber, String phone) {
		return new NotificationEvent(
				"evt-sms-001", "corr-sms-001", NotificationEventType.ACCOUNT_ACTIVE,
				"acct-id-001", accountNumber, "CUST-001",
				null, "Alice", phone,
				NotificationChannel.SMS, Instant.now(), Map.of());
	}
}
