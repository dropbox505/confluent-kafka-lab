package com.cflt.account.lab.kafka.notification;

import com.cflt.account.lab.dto.NotificationEvent;
import com.cflt.account.lab.enums.NotificationStatus;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class PushNotificationService {

    public NotificationStatus send(NotificationEvent event) {
        try {
            String[] payload = buildPayload(event);
            log.info("NOTIFICATION PUSH | accountId={} recipient='{}' title='{}' correlationId={}",
                    event.accountId(),
                    event.recipientName() != null ? event.recipientName() : "unknown",
                    payload[0],
                    event.correlationId());
            log.info("PUSH PAYLOAD | title='{}' body='{}' accountId={}",
                    payload[0], payload[1], event.accountId());
            return NotificationStatus.SENT;
        } catch (Exception ex) {
            log.error("Failed to send push notification eventId={} accountId={}: {}",
                    event.eventId(), event.accountId(), ex.getMessage(), ex);
            return NotificationStatus.FAILED;
        }
    }

    private static String[] buildPayload(NotificationEvent event) {
        return switch (event.eventType()) {
            case ACCOUNT_PENDING   -> new String[]{
                    "Application Received",
                    "Your account application is being reviewed. We'll notify you once a decision is made."};
            case ACCOUNT_ACTIVE    -> new String[]{
                    "Account Activated",
                    "Your account is now active and ready to use."};
            case ACCOUNT_DORMANT   -> new String[]{
                    "Account Dormant",
                    "Your account has been marked dormant due to inactivity. Log in to reactivate."};
            case ACCOUNT_FROZEN    -> new String[]{
                    "Account Frozen",
                    "Your account has been frozen. Please contact support immediately."};
            case ACCOUNT_SUSPENDED -> new String[]{
                    "Account Suspended",
                    "Your account has been suspended. Please contact support for assistance."};
            case ACCOUNT_CLOSED    -> new String[]{
                    "Account Closed",
                    "Your account has been closed. Thank you for banking with us."};
        };
    }
}
