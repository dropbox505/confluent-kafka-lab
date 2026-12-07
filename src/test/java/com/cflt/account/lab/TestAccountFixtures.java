package com.cflt.account.lab;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;

import com.cflt.account.lab.dto.AccountDto;
import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.AccountType;

public final class TestAccountFixtures {

	private TestAccountFixtures() {
	}

	public static AccountDto account(String id, String accountNumber) {
		return account(id, accountNumber, AccountStatus.ACTIVE);
	}

	public static AccountDto account(String id, String accountNumber, AccountStatus status) {
		Instant createdAt = Instant.parse("2026-01-01T00:00:00Z");
		return new AccountDto(
				id,
				accountNumber,
				"CUST-10000001",
				"Test Account",
				AccountType.SAVINGS,
				status,
				"USD",
				new BigDecimal("125.50"),
				new BigDecimal("125.50"),
				BigDecimal.ZERO.setScale(2),
				new BigDecimal("2.50"),
				"BR1234",
				"BANKUS33",
				"DE89370400440532013000",
				"test@example.com",
				"+12025550123",
				LocalDate.of(2020, 1, 1),
				status == AccountStatus.CLOSED ? LocalDate.of(2026, 1, 1) : null,
				createdAt,
				createdAt,
				createdAt,
				"TEST",
				"TEST");
	}
}
