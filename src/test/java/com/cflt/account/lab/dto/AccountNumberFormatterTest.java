package com.cflt.account.lab.dto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import org.junit.jupiter.api.Test;

class AccountNumberFormatterTest {

	@Test
	void formatsSmallAndLargeSequencesWithMinimumNineDigits() {
		assertThat(AccountNumberFormatter.format(0)).isEqualTo("ACCT-000000000");
		assertThat(AccountNumberFormatter.format(42)).isEqualTo("ACCT-000000042");
		assertThat(AccountNumberFormatter.format(1_234_567_890L)).isEqualTo("ACCT-1234567890");
	}

	@Test
	void rejectsNegativeSequence() {
		assertThatIllegalArgumentException()
				.isThrownBy(() -> AccountNumberFormatter.format(-1))
				.withMessage("Account sequence must not be negative");
	}
}
