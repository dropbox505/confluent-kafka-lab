package com.cflt.account.lab.entity;

import java.math.BigDecimal;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Objects;

import com.cflt.account.lab.dto.AccountDto;
import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.AccountType;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.Table;
import org.hibernate.annotations.JdbcTypeCode;
import lombok.Data;

/**
 * JPA entity for the {@code accounts} table (see V1__create_accounts_table.sql).
 * Use {@link #fromDto(AccountDto)} and {@link #toDto()} to convert to and from the account DTO.
 */

@Data
@Entity
@Table(name = "accounts")
public class AccountEntity {

    @Id
    @Column(name = "account_id", length = 36, nullable = false, updatable = false)
    private String accountId;

    @Column(name = "account_number", length = 30, nullable = false, unique = true)
    private String accountNumber;

    @Column(name = "customer_id", length = 30, nullable = false)
    private String customerId;

    @Column(name = "account_holder_name", length = 200, nullable = false)
    private String accountHolderName;

    @Enumerated(EnumType.STRING)
    @Column(name = "account_type", length = 20, nullable = false)
    private AccountType accountType;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", length = 20, nullable = false)
    private AccountStatus status;

    @JdbcTypeCode(Types.CHAR)
    @Column(name = "currency", nullable = false, length = 3, columnDefinition = "char(3)")
    private String currency;

    @Column(name = "balance", nullable = false, precision = 19, scale = 2)
    private BigDecimal balance;

    @Column(name = "available_balance", nullable = false, precision = 19, scale = 2)
    private BigDecimal availableBalance;

    @Column(name = "overdraft_limit", nullable = false, precision = 19, scale = 2)
    private BigDecimal overdraftLimit;

    @Column(name = "interest_rate", nullable = false, precision = 5, scale = 2)
    private BigDecimal interestRate;

    @Column(name = "branch_code", length = 20)
    private String branchCode;

    @Column(name = "bank_code", length = 11)
    private String bankCode;

    @Column(name = "iban", length = 34)
    private String iban;

    @Column(name = "email", length = 254)
    private String email;

    @Column(name = "phone_number", length = 20)
    private String phoneNumber;

    @Column(name = "opened_date", nullable = false)
    private LocalDate openedDate;

    @Column(name = "closed_date")
    private LocalDate closedDate;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    // The database trigger overwrites this with now() on every UPDATE
    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @Column(name = "last_transaction_at")
    private Instant lastTransactionAt;

    @Column(name = "created_by", length = 100)
    private String createdBy;

    @Column(name = "updated_by", length = 100)
    private String updatedBy;

    @Column(name = "deleted", nullable = false, columnDefinition = "boolean not null default false")
    private boolean deleted;

    @Column(name = "deleted_at")
    private Instant deletedAt;

    /** Required by JPA. */
    protected AccountEntity() {
    }

    @PrePersist
    void onCreate() {
        Instant now = Instant.now();
        if (createdAt == null) {
            createdAt = now;
        }
        if (updatedAt == null) {
            updatedAt = now;
        }
    }

    // ---------- DTO mapping ----------

    public static AccountEntity fromDto(AccountDto dto) {
        AccountEntity e = new AccountEntity();
        e.accountId = dto.accountId();
        e.accountNumber = dto.accountNumber();
        e.customerId = dto.customerId();
        e.accountHolderName = dto.accountHolderName();
        e.accountType = dto.accountType();
        e.status = dto.status();
        e.currency = dto.currency();
        e.balance = dto.balance();
        e.availableBalance = dto.availableBalance();
        e.overdraftLimit = dto.overdraftLimit();
        e.interestRate = dto.interestRate();
        e.branchCode = dto.branchCode();
        e.bankCode = dto.bankCode();
        e.iban = dto.iban();
        e.email = dto.email();
        e.phoneNumber = dto.phoneNumber();
        e.openedDate = dto.openedDate();
        e.closedDate = dto.closedDate();
        e.createdAt = dto.createdAt();
        e.updatedAt = dto.updatedAt();
        e.lastTransactionAt = dto.lastTransactionAt();
        e.createdBy = dto.createdBy();
        e.updatedBy = dto.updatedBy();
        return e;
    }

    public AccountDto toDto() {
        return new AccountDto(
                accountId, accountNumber, customerId, accountHolderName,
                accountType, status, currency,
                balance, availableBalance, overdraftLimit, interestRate,
                branchCode, bankCode, iban, email, phoneNumber,
                openedDate, closedDate,
                createdAt, updatedAt, lastTransactionAt,
                createdBy, updatedBy);
    }

    

    // ---------- identity (based on the primary key only) ----------

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof AccountEntity other)) {
            return false;
        }
        return accountId != null && accountId.equals(other.accountId);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(accountId);
    }

    /** Deliberately excludes personal data (name, email, phone, IBAN). */
    @Override
    public String toString() {
        return "AccountEntity{accountId=" + accountId
                + ", accountNumber=" + accountNumber
                + ", type=" + accountType
                + ", status=" + status + "}";
    }
}