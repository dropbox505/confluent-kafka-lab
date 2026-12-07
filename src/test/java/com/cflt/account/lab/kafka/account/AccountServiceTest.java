package com.cflt.account.lab.kafka.account;

import static com.cflt.account.lab.TestAccountFixtures.account;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyIterable;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.springframework.dao.DataIntegrityViolationException;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import com.cflt.account.lab.dto.AccountDto;
import com.cflt.account.lab.entity.AccountEntity;
import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.AccountType;
import com.cflt.account.lab.kafka.account.AccountService;
import com.cflt.account.lab.repository.AccountRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;

@ExtendWith(MockitoExtension.class)
class AccountServiceTest {

	@Mock
	private AccountRepository repository;

	private AccountService service;

	@BeforeEach
	void setUp() {
		service = new AccountService(repository);
	}

	@Test
	void savesValidAccountAndReturnsPersistedDto() {
		AccountDto dto = account("id-1", "ACCT-000000001");
		when(repository.save(any(AccountEntity.class))).thenAnswer(invocation -> invocation.getArgument(0));

		assertThat(service.save(dto)).isEqualTo(dto);
		verify(repository).findById("id-1");
	}

	@Test
	void rejectsMissingOrInvalidAccountFieldsBeforePersistence() {
		assertThatIllegalArgumentException().isThrownBy(() -> service.save(null));
		assertThatIllegalArgumentException().isThrownBy(() -> service.save(account(" ", "ACCT-1")));
		assertThatIllegalArgumentException().isThrownBy(() -> service.save(account("id-1", " ")));
		AccountDto invalidCustomer = new AccountDto(
				"id-1", "ACCT-1", " ", "Name", AccountType.SAVINGS, AccountStatus.ACTIVE, "USD",
				java.math.BigDecimal.ONE, java.math.BigDecimal.ONE, java.math.BigDecimal.ZERO,
				java.math.BigDecimal.ZERO, null, null, null, null, null,
				java.time.LocalDate.now(), null, null, null, null, null, null);
		assertThatIllegalArgumentException().isThrownBy(() -> service.save(invalidCustomer));
		verify(repository, never()).save(any(AccountEntity.class));
	}

	@Test
	void doesNotUpdateSoftDeletedAccount() {
		AccountDto dto = account("id-1", "ACCT-000000001");
		AccountEntity deleted = AccountEntity.fromDto(dto);
		deleted.setDeleted(true);
		when(repository.findById(dto.accountId())).thenReturn(Optional.of(deleted));

		assertThatIllegalArgumentException()
				.isThrownBy(() -> service.save(dto))
				.withMessage("A soft-deleted account cannot be updated");
		verify(repository, never()).save(any(AccountEntity.class));
	}

	@Test
	void saveIfAbsentSkipsDuplicateIdAndDuplicateNumber() {
		AccountDto dto = account("id-1", "ACCT-000000001");
		when(repository.existsById("id-1")).thenReturn(true);
		assertThat(service.saveIfAbsent(dto)).isFalse();
		verify(repository, never()).existsByAccountNumber(any());

		when(repository.existsById("id-2")).thenReturn(false);
		when(repository.existsByAccountNumber("ACCT-000000002")).thenReturn(true);
		assertThat(service.saveIfAbsent(account("id-2", "ACCT-000000002"))).isFalse();
		verify(repository, never()).save(any(AccountEntity.class));
	}

	@Test
	void saveIfAbsentInsertsOnlyWhenBothKeysAreUnused() {
		AccountDto dto = account("id-1", "ACCT-000000001");
		when(repository.existsById("id-1")).thenReturn(false);
		when(repository.existsByAccountNumber("ACCT-000000001")).thenReturn(false);

		assertThat(service.saveIfAbsent(dto)).isTrue();
		verify(repository).saveAndFlush(any(AccountEntity.class));
	}

	@Test
	void saveIfAbsentHandlesConcurrentDuplicateWithoutThrowingOrPropagating() {
		AccountDto dto = account("id-race", "ACCT-000000099");
		when(repository.existsById("id-race")).thenReturn(false);
		when(repository.existsByAccountNumber("ACCT-000000099")).thenReturn(false);
		doThrow(new DataIntegrityViolationException("unique constraint violation"))
				.when(repository).saveAndFlush(any(AccountEntity.class));

		assertThat(service.saveIfAbsent(dto)).isFalse();
	}

	@Test
	void batchSaveSkipsExistingIdsAndDuplicateNumbersAndHandlesEmptyInput() {
		assertThat(service.saveAllIfAbsent(null)).isZero();
		assertThat(service.saveAllIfAbsent(List.of())).isZero();

		AccountDto existing = account("id-1", "ACCT-000000001");
		AccountDto duplicateId = account("id-1", "ACCT-000000002");
		AccountDto duplicateNumber = account("id-3", "ACCT-000000001");
		AccountDto fresh = account("id-4", "ACCT-000000004");
		when(repository.findAllById(anyIterable())).thenReturn(List.of(AccountEntity.fromDto(existing)));
		when(repository.existsByAccountNumber("ACCT-000000004")).thenReturn(false);

		assertThat(service.saveAllIfAbsent(List.of(existing, duplicateId, duplicateNumber, fresh))).isEqualTo(1);
		ArgumentCaptor<Iterable<AccountEntity>> saved = ArgumentCaptor.forClass(Iterable.class);
		verify(repository).saveAll(saved.capture());
		assertThat(saved.getValue()).extracting(AccountEntity::getAccountId).containsExactly("id-4");
	}

	@Test
	void batchSaveRejectsAnyInvalidDtoBeforeWriting() {
		assertThatIllegalArgumentException()
				.isThrownBy(() -> service.saveAllIfAbsent(Arrays.asList(account("id-1", "ACCT-1"), null)));
		verify(repository, never()).saveAll(anyIterable());
	}

	@Test
	void updatesStatusAndMaintainsClosedDate() {
		AccountEntity entity = AccountEntity.fromDto(account("id-1", "ACCT-000000001"));
		when(repository.findByAccountIdAndDeletedFalse("id-1")).thenReturn(Optional.of(entity));
		when(repository.save(any(AccountEntity.class))).thenAnswer(invocation -> invocation.getArgument(0));

		AccountDto closed = service.updateStatus("id-1", AccountStatus.CLOSED, "operator").orElseThrow();
		assertThat(closed.status()).isEqualTo(AccountStatus.CLOSED);
		assertThat(closed.closedDate()).isEqualTo(java.time.LocalDate.now(java.time.ZoneOffset.UTC));
		assertThat(closed.updatedBy()).isEqualTo("operator");

		AccountDto reopened = service.updateStatus("id-1", AccountStatus.ACTIVE, "operator").orElseThrow();
		assertThat(reopened.closedDate()).isNull();
	}

	@Test
	void updateStatusReturnsEmptyAndRejectsInvalidInputs() {
		when(repository.findByAccountIdAndDeletedFalse("missing")).thenReturn(Optional.empty());
		assertThat(service.updateStatus("missing", AccountStatus.ACTIVE, "operator")).isEmpty();
		assertThatIllegalArgumentException().isThrownBy(() -> service.updateStatus(" ", AccountStatus.ACTIVE, "x"));
		assertThatIllegalArgumentException().isThrownBy(() -> service.updateStatus("id", null, "x"));
	}

	@Test
	void softDeleteMarksRecordAndReturnsFalseWhenNotFound() {
		AccountEntity entity = AccountEntity.fromDto(account("id-1", "ACCT-000000001"));
		when(repository.findByAccountIdAndDeletedFalse("id-1")).thenReturn(Optional.of(entity));
		when(repository.findByAccountIdAndDeletedFalse("missing")).thenReturn(Optional.empty());

		assertThat(service.softDelete("id-1")).isTrue();
		assertThat(entity.isDeleted()).isTrue();
		assertThat(entity.getDeletedAt()).isNotNull();
		assertThat(entity.getUpdatedBy()).isEqualTo("WEB_UI");
		assertThat(service.softDelete("missing")).isFalse();
		assertThatIllegalArgumentException().isThrownBy(() -> service.softDelete(" "));
	}

	@Test
	void readsAccountsAndRejectsBlankKeys() {
		AccountDto dto = account("id-1", "ACCT-000000001");
		AccountEntity entity = AccountEntity.fromDto(dto);
		when(repository.findByAccountIdAndDeletedFalse("id-1")).thenReturn(Optional.of(entity));
		when(repository.findByAccountNumberAndDeletedFalse("ACCT-000000001")).thenReturn(Optional.of(entity));
		when(repository.findByCustomerIdAndDeletedFalse("customer")).thenReturn(List.of(entity));

		assertThat(service.getById("id-1")).contains(dto);
		assertThat(service.getByAccountNumber("ACCT-000000001")).contains(dto);
		assertThat(service.getByCustomerId("customer")).containsExactly(dto);
		assertThatIllegalArgumentException().isThrownBy(() -> service.getById(" "));
		assertThatIllegalArgumentException().isThrownBy(() -> service.getByAccountNumber(null));
		assertThatIllegalArgumentException().isThrownBy(() -> service.getByCustomerId(" "));
	}

	@Test
	void searchesWithEveryCombinationOfTypeAndStatusFilters() {
		AccountEntity entity = AccountEntity.fromDto(account("id-1", "ACCT-000000001"));
		Page<AccountEntity> entities = new PageImpl<>(List.of(entity));
		var pageable = PageRequest.of(0, 10);
		when(repository.findByDeletedFalse(pageable)).thenReturn(entities);
		when(repository.findByAccountTypeAndDeletedFalse(AccountType.SAVINGS, pageable)).thenReturn(entities);
		when(repository.findByStatusAndDeletedFalse(AccountStatus.ACTIVE, pageable)).thenReturn(entities);
		when(repository.findByAccountTypeAndStatusAndDeletedFalse(
				AccountType.SAVINGS, AccountStatus.ACTIVE, pageable)).thenReturn(entities);

		assertThat(service.search(null, null, pageable).getContent()).containsExactly(entity.toDto());
		assertThat(service.search(AccountType.SAVINGS, null, pageable).getContent()).containsExactly(entity.toDto());
		assertThat(service.search(null, AccountStatus.ACTIVE, pageable).getContent()).containsExactly(entity.toDto());
		assertThat(service.search(AccountType.SAVINGS, AccountStatus.ACTIVE, pageable).getContent())
				.containsExactly(entity.toDto());
	}

	@Test
	void returnsCountsAndMaximumSequence() {
		when(repository.countByDeletedFalse()).thenReturn(5L);
		com.cflt.account.lab.repository.AccountRepository.StatusCount activeCount =
				mock(com.cflt.account.lab.repository.AccountRepository.StatusCount.class);
		when(activeCount.getStatus()).thenReturn("ACTIVE");
		when(activeCount.getCnt()).thenReturn(3L);
		com.cflt.account.lab.repository.AccountRepository.StatusCount pendingCount =
				mock(com.cflt.account.lab.repository.AccountRepository.StatusCount.class);
		when(pendingCount.getStatus()).thenReturn("PENDING");
		when(pendingCount.getCnt()).thenReturn(1L);
		when(repository.countByStatusGrouped()).thenReturn(List.of(activeCount, pendingCount));
		when(repository.findMaxAccountSequence()).thenReturn(123L);

		assertThat(service.countAll()).isEqualTo(5L);
		Map<AccountStatus, Long> counts = service.getStatusCounts();
		assertThat(counts).hasSize(AccountStatus.values().length)
				.containsEntry(AccountStatus.ACTIVE, 3L)
				.containsEntry(AccountStatus.PENDING, 1L)
				.containsEntry(AccountStatus.DORMANT, 0L);
		assertThat(service.getMaxAccountSequence()).isEqualTo(123L);
	}

	@Test
	void getStatusCountsReturnsZeroForAllStatusesWhenTableEmpty() {
		when(repository.countByStatusGrouped()).thenReturn(List.of());
		Map<AccountStatus, Long> counts = service.getStatusCounts();
		assertThat(counts).hasSize(AccountStatus.values().length);
		counts.values().forEach(v -> assertThat(v).isZero());
	}
}
