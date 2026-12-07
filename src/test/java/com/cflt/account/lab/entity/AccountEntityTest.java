package com.cflt.account.lab.entity;

import static com.cflt.account.lab.TestAccountFixtures.account;
import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;

import org.junit.jupiter.api.Test;

import com.cflt.account.lab.dto.AccountDto;
import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.AccountType;

class AccountEntityTest {

	@Test
	void mapsAllDtoFieldsAndUsesAccountIdForIdentity() {
		var dto = account("id-1", "ACCT-000000001");
		AccountEntity entity = AccountEntity.fromDto(dto);

		assertThat(entity.toDto()).isEqualTo(dto);
		assertThat(entity).isEqualTo(AccountEntity.fromDto(dto));
		assertThat(entity).isNotEqualTo(AccountEntity.fromDto(account("id-2", "ACCT-000000001")));
		assertThat(entity).isNotEqualTo(null);
		assertThat(entity).isNotEqualTo("id-1");
		assertThat(entity.hashCode()).isEqualTo("id-1".hashCode());
		assertThat(entity.toString()).contains("id-1", "ACCT-000000001", "SAVINGS", "ACTIVE")
				.doesNotContain("Test Account", "test@example.com", "DE89370400440532013000");
	}

	@Test
	void initializesOnlyMissingCreationTimestamps() {
		AccountEntity entity = new AccountEntity();
		entity.onCreate();
		assertThat(entity.getCreatedAt()).isNotNull();
		assertThat(entity.getUpdatedAt()).isNotNull();
		assertThat(entity.getUpdatedAt()).isEqualTo(entity.getCreatedAt());

		Instant created = Instant.parse("2020-01-01T00:00:00Z");
		Instant updated = Instant.parse("2020-01-02T00:00:00Z");
		entity.setCreatedAt(created);
		entity.setUpdatedAt(updated);
		entity.onCreate();
		assertThat(entity.getCreatedAt()).isEqualTo(created);
		assertThat(entity.getUpdatedAt()).isEqualTo(updated);

		AccountEntity noId = new AccountEntity();
		assertThat(noId.hashCode()).isZero();
		assertThat(noId).isEqualTo(noId);
	}

	@Test
	void nullOptionalFieldsRoundtripCorrectly() {
		Instant now = Instant.parse("2026-01-01T00:00:00Z");
		AccountDto dto = new AccountDto(
				"id-opt", "ACCT-000000099", "CUST-001", "Alice",
				AccountType.SAVINGS, AccountStatus.ACTIVE, "USD",
				BigDecimal.TEN, BigDecimal.TEN, BigDecimal.ZERO, new BigDecimal("1.00"),
				null, null, null, null, null,
				LocalDate.of(2020, 1, 1), null,
				now, now, null, "SYS", "SYS");

		AccountEntity entity = AccountEntity.fromDto(dto);

		assertThat(entity.getBranchCode()).isNull();
		assertThat(entity.getBankCode()).isNull();
		assertThat(entity.getIban()).isNull();
		assertThat(entity.getEmail()).isNull();
		assertThat(entity.getPhoneNumber()).isNull();
		assertThat(entity.getClosedDate()).isNull();
		assertThat(entity.getLastTransactionAt()).isNull();
		assertThat(entity.toDto()).isEqualTo(dto);
	}

	@Test
	void deletedDefaultsFalseAfterFromDto() {
		AccountEntity entity = AccountEntity.fromDto(account("id-del", "ACCT-000000002"));
		assertThat(entity.isDeleted()).isFalse();
		assertThat(entity.getDeletedAt()).isNull();
	}

	@Test
	void softDeleteFieldsCanBeSet() {
		AccountEntity entity = AccountEntity.fromDto(account("id-soft", "ACCT-000000003"));
		Instant deletedAt = Instant.parse("2026-06-01T12:00:00Z");
		entity.setDeleted(true);
		entity.setDeletedAt(deletedAt);

		assertThat(entity.isDeleted()).isTrue();
		assertThat(entity.getDeletedAt()).isEqualTo(deletedAt);
	}
}
