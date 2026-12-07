package com.cflt.account.lab.kafka.notification;

import com.cflt.account.lab.dto.NotificationEvent;
import com.cflt.account.lab.enums.NotificationStatus;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class SmsNotificationService {

    public NotificationStatus send(NotificationEvent event) {
        if (event.recipientPhone() == null || event.recipientPhone().isBlank()) {
            log.warn("Skipping SMS notification — no phone number eventId={} accountId={}",
                    event.eventId(), event.accountId());
            return NotificationStatus.SKIPPED;
        }
        try {
            log.info("NOTIFICATION SMS | to={} eventType={} accountNumber={} correlationId={}",
                    event.recipientPhone(),
                    event.eventType(),
                    maskAccountNumber(event.accountNumber()),
                    event.correlationId());
            logSmsBody(event);
            return NotificationStatus.SENT;
        } catch (Exception ex) {
            log.error("Failed to send SMS notification eventId={} to={}: {}",
                    event.eventId(), event.recipientPhone(), ex.getMessage(), ex);
            return NotificationStatus.FAILED;
        }
    }

    private static void logSmsBody(NotificationEvent event) {
        String message = switch (event.eventType()) {
            case ACCOUNT_PENDING   -> "Your account application is under review.";
            case ACCOUNT_ACTIVE    -> "Your account is now active.";
            case ACCOUNT_DORMANT   -> "Your account has been marked dormant due to inactivity.";
            case ACCOUNT_FROZEN    -> "Your account has been frozen. Please contact support immediately.";
            case ACCOUNT_SUSPENDED -> "Your account has been suspended. Please contact support.";
            case ACCOUNT_CLOSED    -> "Your account has been closed.";
        };
        log.info("SMS BODY | to={} message='{}'", event.recipientPhone(), message);
    }

    private static String maskAccountNumber(String accountNumber) {
        if (accountNumber == null || accountNumber.length() <= 4) {
            return accountNumber;
        }
        return "*".repeat(accountNumber.length() - 4) + accountNumber.substring(accountNumber.length() - 4);
    }
}
