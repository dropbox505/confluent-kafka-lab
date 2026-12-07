package com.cflt.account.lab.repository;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;

import com.cflt.account.lab.entity.AccountEntity;
import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.AccountType;

@Repository
public interface AccountRepository extends JpaRepository<AccountEntity, String> {

    Optional<AccountEntity> findByAccountIdAndDeletedFalse(String accountId);

    boolean existsByAccountNumber(String accountNumber);

    Optional<AccountEntity> findByAccountNumberAndDeletedFalse(String accountNumber);

    List<AccountEntity> findByAccountNumberIn(Collection<String> accountNumbers);

    List<AccountEntity> findByCustomerIdAndDeletedFalse(String customerId);

    Page<AccountEntity> findByDeletedFalse(Pageable pageable);

    Page<AccountEntity> findByStatusAndDeletedFalse(AccountStatus status, Pageable pageable);

    Page<AccountEntity> findByAccountTypeAndDeletedFalse(AccountType accountType, Pageable pageable);

    Page<AccountEntity> findByAccountTypeAndStatusAndDeletedFalse(
            AccountType accountType, AccountStatus status, Pageable pageable);

    long countByStatusAndDeletedFalse(AccountStatus status);

    long countByDeletedFalse();

    /**
     * Highest numeric part of ACCT-xxxxxxxxx account numbers (0 if none). Use it to initialise
     * {@code app.account.start-seq} so generated numbers continue after a restart.
     */
    @Query(value = """
            SELECT COALESCE(MAX(CAST(SUBSTRING(account_number FROM 6) AS BIGINT)), 0)
            FROM accounts
            WHERE account_number ~ '^ACCT-[0-9]+$'
            """, nativeQuery = true)
    long findMaxAccountSequence();

    @Query(value = """
            SELECT status, COUNT(*) AS cnt
            FROM accounts
            WHERE deleted = false
            GROUP BY status
            """, nativeQuery = true)
    List<StatusCount> countByStatusGrouped();

    interface StatusCount {
        String getStatus();
        long getCnt();
    }

}