package com.cflt.account.lab.dto;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.Set;
import java.util.stream.Collectors;

import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.AccountType;
import org.junit.jupiter.api.Test;

class AccountDtoGeneratorTest {

	@Test
	void generatesRequestedNumberOfConsistentAccounts() {
		assertThat(AccountDtoGenerator.generate(0)).isEmpty();
		org.assertj.core.api.Assertions.assertThatIllegalArgumentException()
				.isThrownBy(() -> AccountDtoGenerator.generate(-1));

		var accounts = AccountDtoGenerator.generate(1_000);
		assertThat(accounts).hasSize(1_000);
		Set<AccountStatus> statuses = accounts.stream().map(AccountDto::status).collect(Collectors.toSet());
		Set<AccountType> types = accounts.stream().map(AccountDto::accountType).collect(Collectors.toSet());
		assertThat(statuses).containsExactlyInAnyOrder(AccountStatus.values());
		assertThat(types).containsExactlyInAnyOrder(AccountType.values());
		assertThat(accounts).extracting(AccountDto::accountNumber).doesNotHaveDuplicates();

		for (AccountDto account : accounts) {
			assertThat(account.accountId()).matches("ACCT-[1-9]\\d{7}");
			assertThat(account.accountNumber()).matches("ACCT-\\d{9,}");
			assertThat(account.customerId()).matches("CUST-[1-9]\\d{7}");
			assertThat(account.branchCode()).matches("BR\\d{4}");
			assertThat(account.iban()).matches("DE\\d{20}");
			assertThat(account.balance()).isNotNegative();
			assertThat(account.availableBalance()).isNotNegative();
			assertThat(account.overdraftLimit()).isNotNegative();
			assertThat(account.interestRate()).isNotNegative();

			if (account.status() == AccountStatus.CLOSED) {
				assertThat(account.balance()).isEqualByComparingTo(BigDecimal.ZERO);
				assertThat(account.availableBalance()).isEqualByComparingTo(BigDecimal.ZERO);
				assertThat(account.closedDate()).isNotNull();
			} else {
				assertThat(account.closedDate()).isNull();
			}
			if (account.status() == AccountStatus.FROZEN || account.status() == AccountStatus.SUSPENDED) {
				assertThat(account.availableBalance()).isEqualByComparingTo(BigDecimal.ZERO);
			}
			if (account.accountType() == AccountType.CURRENT) {
				assertThat(account.overdraftLimit()).isBetween(BigDecimal.ZERO, new BigDecimal("50000.00"));
				assertThat(account.interestRate()).isEqualByComparingTo(BigDecimal.ZERO);
			} else {
				assertThat(account.overdraftLimit()).isEqualByComparingTo(BigDecimal.ZERO);
			}
			assertThat(account.createdAt()).isBeforeOrEqualTo(account.updatedAt());
			assertThat(account.lastTransactionAt()).isBeforeOrEqualTo(account.updatedAt());
		}
	}
}
