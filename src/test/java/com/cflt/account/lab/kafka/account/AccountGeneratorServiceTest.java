package com.cflt.account.lab.kafka.account;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import com.cflt.account.lab.dto.AccountDto;
import com.cflt.account.lab.dto.AccountNumberFormatter;
import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.AccountType;
import com.cflt.account.lab.kafka.account.AccountGeneratorService;
import com.cflt.account.lab.kafka.account.AccountService;

import org.junit.jupiter.api.Test;

class AccountGeneratorServiceTest {

	@Test
	void reservesUniqueSequenceRangesAfterPersistedMaximum() {
		AccountService accountService = mock(AccountService.class);
		when(accountService.getMaxAccountSequence()).thenReturn(100_000_005L);
		AccountGeneratorService generator = new AccountGeneratorService(accountService);

		List<AccountDto> generated = generator.generateAccounts(3);
		assertThat(generated).extracting(AccountDto::accountNumber)
				.containsExactly("ACCT-100000006", "ACCT-100000007", "ACCT-100000008");
		assertThat(generator.nextAccountNumber()).isEqualTo("ACCT-100000009");
		assertThat(generator.generateAccount().accountNumber()).isEqualTo("ACCT-100000010");
		verify(accountService, org.mockito.Mockito.times(3)).getMaxAccountSequence();
	}

	@Test
	void handlesEmptyAndNegativeBatchSizes() {
		AccountService accountService = mock(AccountService.class);
		AccountGeneratorService generator = new AccountGeneratorService(accountService);

		assertThat(generator.generateAccounts(0)).isEmpty();
		assertThatIllegalArgumentException()
				.isThrownBy(() -> generator.generateAccounts(-1))
				.withMessage("count must not be negative");
		org.mockito.Mockito.verifyNoInteractions(accountService);
	}

	@Test
	void generatesPreviewWithoutConsumingPersistentSequence() {
		AccountService accountService = mock(AccountService.class);
		AccountGeneratorService generator = new AccountGeneratorService(accountService);

		AccountDto preview = generator.generateAccountPreview();
		assertThat(preview.accountNumber()).isEqualTo(AccountNumberFormatter.format(0));
		assertThat(preview.accountId()).isNotBlank();
		assertThat(preview.customerId()).matches("CUST-[1-9]\\d{7}");
		assertThat(preview.accountHolderName()).contains(" ");
		assertThat(preview.currency()).hasSize(3);
		org.mockito.Mockito.verifyNoInteractions(accountService);
	}

	@Test
	void generateAccountsBatchProducesDistinctAccountNumbers() {
		AccountService accountService = mock(AccountService.class);
		when(accountService.getMaxAccountSequence()).thenReturn(0L);
		AccountGeneratorService generator = new AccountGeneratorService(accountService);

		List<AccountDto> batch = generator.generateAccounts(500);
		Set<String> numbers = batch.stream().map(AccountDto::accountNumber).collect(Collectors.toSet());
		assertThat(numbers).hasSize(500);

		Set<String> ids = batch.stream().map(AccountDto::accountId).collect(Collectors.toSet());
		assertThat(ids).hasSize(500);
	}

	@Test
	void generateAccountNoArgReturnsValidFullyPopulatedDto() {
		AccountService accountService = mock(AccountService.class);
		when(accountService.getMaxAccountSequence()).thenReturn(0L);
		AccountGeneratorService generator = new AccountGeneratorService(accountService);

		AccountDto account = generator.generateAccount();

		assertThat(account.accountId()).isNotBlank();
		assertThat(account.accountNumber()).matches("ACCT-\\d{9,}");
		assertThat(account.customerId()).matches("CUST-[1-9]\\d{7}");
		assertThat(account.accountHolderName()).contains(" ");
		assertThat(account.email()).endsWith("@gmail.com");
		assertThat(account.phoneNumber()).startsWith("+91");
		assertThat(account.branchCode()).startsWith("BR");
		assertThat(account.iban()).startsWith("DE");
		assertThat(account.createdBy()).isEqualTo("SYSTEM");
		assertThat(account.updatedBy()).isEqualTo("SYSTEM");
		assertThat(account.openedDate()).isNotNull().isBefore(java.time.LocalDate.now().plusDays(1));
		assertThat(account.balance()).isNotNegative();
		assertThat(account.interestRate()).isNotNegative();
	}

	@Test
	void generatedAccountsRespectFinancialAndIdentifierInvariantsAcrossStatusesAndTypes() {
		AccountService accountService = mock(AccountService.class);
		when(accountService.getMaxAccountSequence()).thenReturn(0L);
		AccountGeneratorService generator = new AccountGeneratorService(accountService);

		List<AccountDto> accounts = generator.generateAccounts(1_000);
		assertThat(accounts).hasSize(1_000);
		Set<AccountStatus> statuses = accounts.stream().map(AccountDto::status).collect(Collectors.toSet());
		Set<AccountType> types = accounts.stream().map(AccountDto::accountType).collect(Collectors.toSet());
		assertThat(statuses).containsExactlyInAnyOrder(AccountStatus.values());
		assertThat(types).containsExactlyInAnyOrder(AccountType.values());

		for (AccountDto account : accounts) {
			assertThat(account.accountNumber()).matches("ACCT-\\d{9,}");
			assertThat(account.customerId()).matches("CUST-[1-9]\\d{7}");
			assertThat(account.branchCode()).matches("BR\\d{4}");
			assertThat(account.iban()).matches("DE\\d{20}");
			assertThat(account.email()).contains("@gmail.com");
			assertThat(account.phoneNumber()).matches("\\+91[6-9]\\d{9}");
			assertThat(account.openedDate()).isBefore(java.time.LocalDate.now());
			assertThat(account.updatedAt()).isAfterOrEqualTo(account.createdAt());
			assertThat(account.lastTransactionAt()).isAfterOrEqualTo(account.createdAt());
			assertThat(account.lastTransactionAt()).isBeforeOrEqualTo(account.updatedAt());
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
			if (account.accountType() != AccountType.CURRENT) {
				assertThat(account.overdraftLimit()).isEqualByComparingTo(BigDecimal.ZERO);
			}
		}
	}
}
