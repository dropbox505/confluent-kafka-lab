package com.cflt.account.lab.kafka.account;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import com.cflt.account.lab.dto.AccountDto;
import com.cflt.account.lab.entity.AccountEntity;
import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.AccountType;
import com.cflt.account.lab.repository.AccountRepository;

/**
 * Persistence and query operations for accounts.
 *
 * <p>Write methods are transactional; read methods use read-only transactions. The
 * {@code saveIfAbsent*} methods are idempotent for duplicate account writes.
 *
 * <p>Logging never includes personal data (names, email, phone, IBAN).
 */
@Service
@Transactional(readOnly = true)
public class AccountService {

    private static final Logger log = LoggerFactory.getLogger(AccountService.class);

    private final AccountRepository accountRepository;

    public AccountService(AccountRepository accountRepository) {
        this.accountRepository = accountRepository;
    }

    // =====================================================================
    // Writes
    // =====================================================================

    /** Inserts or updates the account (matched by accountId). */
    @Transactional
    public AccountDto save(AccountDto dto) {
        validate(dto);
        if (accountRepository.findById(dto.accountId())
                .map(AccountEntity::isDeleted)
                .orElse(false)) {
            throw new IllegalArgumentException("A soft-deleted account cannot be updated");
        }
        AccountEntity saved = accountRepository.save(AccountEntity.fromDto(dto));
        log.info("Saved account id={}, number={}, status={}",
                saved.getAccountId(), saved.getAccountNumber(), saved.getStatus());
        return saved.toDto();
    }

    /**
     * Inserts the account only if neither its id nor its account number exists yet.
     *
     * <p>Runs in its own transaction ({@code REQUIRES_NEW}) and calls
     * {@code saveAndFlush} so that any unique-constraint violation from a concurrent
     * insert is raised immediately and caught here rather than propagating to the
     * caller's transaction and marking it rollback-only.
     *
     * @return {@code true} if inserted, {@code false} if skipped as a duplicate
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean saveIfAbsent(AccountDto dto) {
        validate(dto);
        if (accountRepository.existsById(dto.accountId())) {
            log.debug("Skipping duplicate account id={}", dto.accountId());
            return false;
        }
        if (accountRepository.existsByAccountNumber(dto.accountNumber())) {
            log.warn("Skipping account id={}: account number {} already exists",
                    dto.accountId(), dto.accountNumber());
            return false;
        }
        try {
            accountRepository.saveAndFlush(AccountEntity.fromDto(dto));
            log.info("Inserted account id={}, number={}", dto.accountId(), dto.accountNumber());
            return true;
        } catch (DataIntegrityViolationException ex) {
            // A concurrent thread won the race; treat as duplicate.
            log.debug("Concurrent duplicate account id={} number={} — skipping",
                    dto.accountId(), dto.accountNumber());
            return false;
        }
    }

    /**
     * Batch version of {@link #saveIfAbsent(AccountDto)} in a single transaction.
     * Duplicates inside the batch and rows that already exist are skipped.
     *
     * @return number of accounts inserted
     */
    @Transactional
    public int saveAllIfAbsent(List<AccountDto> dtos) {
        if (dtos == null || dtos.isEmpty()) {
            return 0;
        }
        long startNanos = System.nanoTime();
        dtos.forEach(AccountService::validate);

        Set<String> existingIds = accountRepository
                .findAllById(dtos.stream().map(AccountDto::accountId).toList())
                .stream()
                .map(AccountEntity::getAccountId)
                .collect(Collectors.toSet());

        Set<String> seenIds = new HashSet<>(existingIds);
        Set<String> seenNumbers = new HashSet<>();
        List<AccountEntity> toInsert = new ArrayList<>();

        for (AccountDto dto : dtos) {
            boolean newId = seenIds.add(dto.accountId());
            boolean newNumberInBatch = seenNumbers.add(dto.accountNumber());
            if (!newId || !newNumberInBatch || accountRepository.existsByAccountNumber(dto.accountNumber())) {
                log.debug("Skipping duplicate account id={}, number={}", dto.accountId(), dto.accountNumber());
                continue;
            }
            toInsert.add(AccountEntity.fromDto(dto));
        }

        accountRepository.saveAll(toInsert);
        log.info("Batch save: received={}, inserted={}, skipped={}, took={} ms",
                dtos.size(), toInsert.size(), dtos.size() - toInsert.size(),
                (System.nanoTime() - startNanos) / 1_000_000L);
        return toInsert.size();
    }

    /**
     * Changes an account's status and keeps {@code closed_date} consistent with it
     * (set to today when closing, cleared otherwise).
     *
     * @return the updated account, or empty if the id does not exist
     */
    @Transactional
    public Optional<AccountDto> updateStatus(String accountId, AccountStatus newStatus, String updatedBy) {
        requireText(accountId, "accountId");
        if (newStatus == null) {
            throw new IllegalArgumentException("newStatus is required");
        }
        return accountRepository.findByAccountIdAndDeletedFalse(accountId).map(entity -> {
            AccountStatus oldStatus = entity.getStatus();
            entity.setStatus(newStatus);
            entity.setClosedDate(newStatus == AccountStatus.CLOSED ? LocalDate.now(ZoneOffset.UTC) : null);
            entity.setUpdatedBy(updatedBy);
            log.info("Account id={} status changed {} -> {} by {}", accountId, oldStatus, newStatus, updatedBy);
            return accountRepository.save(entity).toDto();
        });
    }

    @Transactional
    public boolean softDelete(String accountId) {
        requireText(accountId, "accountId");
        return accountRepository.findByAccountIdAndDeletedFalse(accountId)
                .map(entity -> {
                    entity.setDeleted(true);
                    entity.setDeletedAt(Instant.now());
                    entity.setUpdatedBy("WEB_UI");
                    accountRepository.save(entity);
                    log.info("Soft-deleted account id={}", accountId);
                    return true;
                })
                .orElse(false);
    }

    // =====================================================================
    // Reads
    // =====================================================================

    public Optional<AccountDto> getById(String accountId) {
        requireText(accountId, "accountId");
        return accountRepository.findByAccountIdAndDeletedFalse(accountId).map(AccountEntity::toDto);
    }

    public Optional<AccountDto> getByAccountNumber(String accountNumber) {
        requireText(accountNumber, "accountNumber");
        return accountRepository.findByAccountNumberAndDeletedFalse(accountNumber).map(AccountEntity::toDto);
    }

    public List<AccountDto> getByCustomerId(String customerId) {
        requireText(customerId, "customerId");
        return accountRepository.findByCustomerIdAndDeletedFalse(customerId)
                .stream().map(AccountEntity::toDto).toList();
    }

    /** Pageable search; pass {@code null} for type and/or status to leave that filter off. */
    public Page<AccountDto> search(AccountType type, AccountStatus status, Pageable pageable) {
        Page<AccountEntity> page;
        if (type != null && status != null) {
            page = accountRepository.findByAccountTypeAndStatusAndDeletedFalse(type, status, pageable);
        } else if (type != null) {
            page = accountRepository.findByAccountTypeAndDeletedFalse(type, pageable);
        } else if (status != null) {
            page = accountRepository.findByStatusAndDeletedFalse(status, pageable);
        } else {
            page = accountRepository.findByDeletedFalse(pageable);
        }
        log.debug("Search type={}, status={} returned {} of {} account(s)",
                type, status, page.getNumberOfElements(), page.getTotalElements());
        return page.map(AccountEntity::toDto);
    }

    public long countAll() {
        return accountRepository.countByDeletedFalse();
    }

    /** Count per status, with every status present (0 when there are none). */
    public Map<AccountStatus, Long> getStatusCounts() {
        Map<AccountStatus, Long> counts = new EnumMap<>(AccountStatus.class);
        for (AccountStatus s : AccountStatus.values()) {
            counts.put(s, 0L);
        }
        accountRepository.countByStatusGrouped()
                .forEach(row -> counts.put(AccountStatus.valueOf(row.getStatus()), row.getCnt()));
        return counts;
    }

    /** Highest ACCT- number stored (0 if none); use it to set {@code app.account.start-seq}. */
    public long getMaxAccountSequence() {
        return accountRepository.findMaxAccountSequence();
    }

    // =====================================================================
    // Helpers
    // =====================================================================

    private static void validate(AccountDto dto) {
        if (dto == null) {
            throw new IllegalArgumentException("account is required");
        }
        requireText(dto.accountId(), "accountId");
        requireText(dto.accountNumber(), "accountNumber");
        requireText(dto.customerId(), "customerId");
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " is required");
        }
    }

}