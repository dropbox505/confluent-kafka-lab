package com.cflt.account.lab.dto;

import java.time.Instant;
import java.util.Map;

import com.cflt.account.lab.enums.NotificationChannel;
import com.cflt.account.lab.enums.NotificationEventType;

import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

/**
 * Kafka event contract for the notification service.
 * Published to notification-topic after every account lifecycle change.
 */
public record NotificationEvent(

        @NotBlank @Size(max = 36)
        String eventId,

        @NotBlank @Size(max = 36)
        String correlationId,

        @NotNull
        NotificationEventType eventType,

        @NotBlank @Size(max = 36)
        String accountId,

        @NotBlank @Size(max = 30)
        String accountNumber,

        @NotBlank @Size(max = 30)
        String customerId,

        @Email @Size(max = 254)
        String recipientEmail,

        @Size(max = 200)
        String recipientName,

        @Size(max = 20)
        String recipientPhone,

        @NotNull
        NotificationChannel channel,

        @NotNull
        Instant occurredAt,

        Map<String, String> metadata

) {}
