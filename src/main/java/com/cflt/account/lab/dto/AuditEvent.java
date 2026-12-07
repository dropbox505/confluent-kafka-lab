package com.cflt.account.lab.dto;

import java.time.Instant;
import java.util.Map;

import com.cflt.account.lab.enums.AuditEventCategory;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

public record AuditEvent(
        @NotBlank @Size(max = 36)  String auditId,
        @NotBlank @Size(max = 100) String eventType,
        @NotNull                   AuditEventCategory category,
        @Size(max = 36)            String correlationId,
        @NotBlank                  String summary,
        @NotBlank @Size(max = 100) String actorId,
        @NotNull                   Instant occurredAt,
        Map<String, String>        metadata
) {}
