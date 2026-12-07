package com.cflt.account.lab.controller;

import static com.cflt.account.lab.TestAccountFixtures.account;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import com.cflt.account.lab.dto.AccountDto;
import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.AccountType;
import com.cflt.account.lab.kafka.account.AccountService;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.Pageable;
import org.springframework.http.HttpStatus;

class AccountControllerTest {

	private final AccountService service = mock(AccountService.class);
	private AccountController controller;

	@BeforeEach
	void setUp() {
		controller = new AccountController(service);
	}

	@Test
	void savesAccountAndReportsIfAbsentInsertOrConflict() {
		AccountDto dto = account("id-1", "ACCT-000000001");
		when(service.save(dto)).thenReturn(dto);
		assertThat(controller.save(dto).getBody()).isEqualTo(dto);

		when(service.saveIfAbsent(dto)).thenReturn(true, false);
		assertThat(controller.saveIfAbsent(dto).getStatusCode()).isEqualTo(HttpStatus.CREATED);
		assertThat(controller.saveIfAbsent(dto).getBody()).isEqualTo(Map.of("inserted", false));
		assertThat(controller.saveIfAbsent(dto).getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
	}

	@Test
	void batchSaveReturnsInsertedCountAndStatusUpdateFindsOrMisses() {
		List<AccountDto> accounts = List.of(account("id-1", "ACCT-000000001"));
		when(service.saveAllIfAbsent(accounts)).thenReturn(1);
		assertThat(controller.saveAllIfAbsent(accounts).getBody()).isEqualTo(Map.of("inserted", 1));

		AccountDto dto = accounts.get(0);
		when(service.updateStatus("id-1", AccountStatus.CLOSED, "operator")).thenReturn(Optional.of(dto));
		assertThat(controller.updateStatus("id-1",
				new AccountController.UpdateStatusRequest(AccountStatus.CLOSED, "operator")).getBody())
				.isEqualTo(dto);
		when(service.updateStatus(eq("missing"), any(), any())).thenReturn(Optional.empty());
		assertThat(controller.updateStatus("missing",
				new AccountController.UpdateStatusRequest(AccountStatus.ACTIVE, "operator")).getStatusCode())
				.isEqualTo(HttpStatus.NOT_FOUND);
	}

	@Test
	void exposesAccountReadSearchAndAggregateEndpoints() {
		AccountDto dto = account("id-1", "ACCT-000000001");
		when(service.getById("id-1")).thenReturn(Optional.of(dto));
		when(service.getById("missing")).thenReturn(Optional.empty());
		when(service.getByAccountNumber("ACCT-000000001")).thenReturn(Optional.of(dto));
		when(service.getByAccountNumber("missing")).thenReturn(Optional.empty());
		when(service.getByCustomerId("customer")).thenReturn(List.of(dto));
		Page<AccountDto> page = new PageImpl<>(List.of(dto));
		when(service.search(AccountType.SAVINGS, AccountStatus.ACTIVE, Pageable.unpaged())).thenReturn(page);
		when(service.countAll()).thenReturn(1L);
		when(service.getStatusCounts()).thenReturn(Map.of(AccountStatus.ACTIVE, 1L));
		when(service.getMaxAccountSequence()).thenReturn(123L);

		assertThat(controller.getById("id-1").getBody()).isEqualTo(dto);
		assertThat(controller.getById("missing").getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
		assertThat(controller.getByAccountNumber("ACCT-000000001").getBody()).isEqualTo(dto);
		assertThat(controller.getByAccountNumber("missing").getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
		assertThat(controller.getByCustomerId("customer").getBody()).containsExactly(dto);
		assertThat(controller.search(AccountType.SAVINGS, AccountStatus.ACTIVE, Pageable.unpaged()).getBody())
				.isEqualTo(page);
		assertThat(controller.countAll().getBody()).isEqualTo(1L);
		assertThat(controller.getStatusCounts().getBody()).containsEntry(AccountStatus.ACTIVE, 1L);
		assertThat(controller.getMaxAccountSequence().getBody()).isEqualTo(123L);
		verify(service).search(AccountType.SAVINGS, AccountStatus.ACTIVE, Pageable.unpaged());
	}
}
