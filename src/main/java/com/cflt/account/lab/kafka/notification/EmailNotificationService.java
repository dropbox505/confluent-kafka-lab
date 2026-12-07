package com.cflt.account.lab.kafka.notification;

import com.cflt.account.lab.dto.NotificationEvent;
import com.cflt.account.lab.enums.NotificationStatus;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class EmailNotificationService {

    public NotificationStatus send(NotificationEvent event) {
        try {
            log.info("NOTIFICATION EMAIL | to={} name={} eventType={} accountNumber={} correlationId={}",
                    event.recipientEmail(),
                    event.recipientName(),
                    event.eventType(),
                    maskAccountNumber(event.accountNumber()),
                    event.correlationId());
            logEmailBody(event);
            return NotificationStatus.SENT;
        } catch (Exception ex) {
            log.error("Failed to send email notification eventId={} to={}: {}",
                    event.eventId(), event.recipientEmail(), ex.getMessage(), ex);
            return NotificationStatus.FAILED;
        }
    }

    private static void logEmailBody(NotificationEvent event) {
        String subject = switch (event.eventType()) {
            case ACCOUNT_PENDING   -> "Your account application is under review";
            case ACCOUNT_ACTIVE    -> "Your account has been activated";
            case ACCOUNT_DORMANT   -> "Your account has been marked dormant due to inactivity";
            case ACCOUNT_FROZEN    -> "Important: Your account has been frozen";
            case ACCOUNT_SUSPENDED -> "Important: Your account has been suspended";
            case ACCOUNT_CLOSED    -> "Your account has been closed";
        };
        log.info("EMAIL BODY | subject='{}' accountNumber={} recipient={}",
                subject, maskAccountNumber(event.accountNumber()), event.recipientEmail());
    }

    private static String maskAccountNumber(String accountNumber) {
        if (accountNumber == null || accountNumber.length() <= 4) {
            return accountNumber;
        }
        return "*".repeat(accountNumber.length() - 4) + accountNumber.substring(accountNumber.length() - 4);
    }
}
