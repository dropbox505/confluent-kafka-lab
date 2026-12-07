package com.cflt.account.lab.kafka.notification;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.cflt.account.lab.dto.NotificationEvent;
import com.cflt.account.lab.enums.NotificationChannel;
import com.cflt.account.lab.enums.NotificationEventType;
import com.cflt.account.lab.enums.NotificationStatus;
import com.cflt.account.lab.kafka.notification.PushNotificationService;

class PushNotificationServiceTest {

	private final PushNotificationService service = new PushNotificationService();

	@Test
	void returnsSentForEveryNotificationEventType() {
		for (NotificationEventType type : NotificationEventType.values()) {
			NotificationEvent event = new NotificationEvent(
					"evt-push-" + type.name(), "corr-1", type,
					"acct-id", "ACCT-001", "CUST-001",
					null, "Alice", null,
					NotificationChannel.PUSH, Instant.now(), Map.of());

			assertThat(service.send(event))
					.as("Expected SENT for eventType=%s", type)
					.isEqualTo(NotificationStatus.SENT);
		}
	}

	@Test
	void returnsSentWhenRecipientNameIsNull() {
		NotificationEvent event = new NotificationEvent(
				"evt-push-001", "corr-001", NotificationEventType.ACCOUNT_ACTIVE,
				"acct-id-001", "ACCT-001", "CUST-001",
				null, null, null,
				NotificationChannel.PUSH, Instant.now(), Map.of());

		assertThat(service.send(event)).isEqualTo(NotificationStatus.SENT);
	}

	@Test
	void returnsSentWithNoEmailOrPhone() {
		NotificationEvent event = new NotificationEvent(
				"evt-push-002", "corr-002", NotificationEventType.ACCOUNT_FROZEN,
				"acct-id-002", "ACCT-002", "CUST-002",
				null, "Bob", null,
				NotificationChannel.PUSH, Instant.now(), Map.of());

		assertThat(service.send(event)).isEqualTo(NotificationStatus.SENT);
	}
}
