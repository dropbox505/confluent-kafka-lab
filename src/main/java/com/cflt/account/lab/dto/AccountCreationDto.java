package com.cflt.account.lab.dto;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.UUID;

import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.AccountType;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import lombok.Data;

@Data
public class AccountCreationDto {

    @NotBlank
    @Size(max = 64)
    private String submissionId;

    @NotBlank
    @Size(max = 30)
    private String customerId;

    @NotBlank
    @Size(max = 200)
    private String accountHolderName;

    @NotNull
    private AccountType accountType;

    @NotNull
    private AccountStatus status;

    @NotBlank
    @Pattern(regexp = "[A-Z]{3}", message = "Currency must be a 3-letter ISO 4217 code (e.g. USD, EUR)")
    private String currency;

    @NotNull
    @DecimalMin("0.00")
    @Digits(integer = 17, fraction = 2)
    private BigDecimal balance;

    @NotNull
    @DecimalMin("0.00")
    @Digits(integer = 17, fraction = 2)
    private BigDecimal availableBalance;

    @NotNull
    @DecimalMin("0.00")
    @Digits(integer = 17, fraction = 2)
    private BigDecimal overdraftLimit;

    @NotNull
    @DecimalMin("0.00")
    @Digits(integer = 3, fraction = 2)
    private BigDecimal interestRate;

    @NotNull
    private LocalDate openedDate;

    @Size(max = 20)
    private String branchCode;

    @Size(max = 11)
    private String bankCode;

    @Size(max = 34)
    private String iban;

    @Email
    @Size(max = 254)
    private String email;

    @Pattern(regexp = "^\\+?[0-9 \\-().]{7,20}$", message = "Invalid phone number format")
    private String phoneNumber;

    @AssertTrue(message = "availableBalance must equal balance plus overdraftLimit")
    public boolean isAvailableBalanceConsistent() {
        if (balance == null || availableBalance == null || overdraftLimit == null) return true;
        return availableBalance.compareTo(balance.add(overdraftLimit)) == 0;
    }

    public static AccountCreationDto fromGeneratedAccount(AccountDto account) {
        AccountCreationDto form = new AccountCreationDto();
        form.submissionId = UUID.randomUUID().toString();
        form.customerId = account.customerId();
        form.accountHolderName = account.accountHolderName();
        form.accountType = account.accountType();
        form.status = account.status();
        form.currency = account.currency();
        form.balance = account.balance();
        form.availableBalance = account.availableBalance();
        form.overdraftLimit = account.overdraftLimit();
        form.interestRate = account.interestRate();
        form.openedDate = account.openedDate();
        form.branchCode = account.branchCode();
        form.bankCode = account.bankCode();
        form.iban = account.iban();
        form.email = account.email();
        form.phoneNumber = account.phoneNumber();
        return form;
    }

}
