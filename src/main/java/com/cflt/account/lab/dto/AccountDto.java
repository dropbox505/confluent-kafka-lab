package com.cflt.account.lab.dto;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.AccountType;

public record AccountDto(
        @NotBlank @Size(max = 36) String accountId,
        @NotBlank @Size(max = 30) String accountNumber,
        @NotBlank @Size(max = 30) String customerId,
        @NotBlank @Size(max = 200) String accountHolderName,
        @NotNull AccountType accountType,
        @NotNull AccountStatus status,
        @NotBlank @Size(min = 3, max = 3) String currency,
        @NotNull @DecimalMin("0.00") @Digits(integer = 17, fraction = 2) BigDecimal balance,
        @NotNull @DecimalMin("0.00") @Digits(integer = 17, fraction = 2) BigDecimal availableBalance,
        @NotNull @DecimalMin("0.00") @Digits(integer = 17, fraction = 2) BigDecimal overdraftLimit,
        @NotNull @DecimalMin("0.00") @Digits(integer = 3, fraction = 2) BigDecimal interestRate,
        @Size(max = 20) String branchCode,
        @Size(max = 11) String bankCode,
        @Size(max = 34) String iban,
        @Email @Size(max = 254) String email,
        @Size(max = 20) String phoneNumber,
        @NotNull LocalDate openedDate,
        LocalDate closedDate,
        Instant createdAt,
        Instant updatedAt,
        Instant lastTransactionAt,
        String createdBy,
        String updatedBy) {
}