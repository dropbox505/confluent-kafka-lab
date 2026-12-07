package com.cflt.account.lab.controller;

import static com.cflt.account.lab.TestAccountFixtures.account;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.EnumMap;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.Pageable;
import org.springframework.ui.ExtendedModelMap;
import org.springframework.validation.BeanPropertyBindingResult;

import com.cflt.account.lab.dto.AccountCreationDto;
import com.cflt.account.lab.dto.AccountDto;
import com.cflt.account.lab.dto.AccountGenerationDto;
import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.AccountType;
import com.cflt.account.lab.exception.KafkaPublishException;
import com.cflt.account.lab.kafka.account.AccountGeneratorService;
import com.cflt.account.lab.kafka.account.AccountProducerService;
import com.cflt.account.lab.kafka.account.AccountService;

import jakarta.servlet.http.HttpServletResponse;

class AccountPageControllerTest {

	private final AccountService accountService = mock(AccountService.class);
	private final AccountGeneratorService generatorService = mock(AccountGeneratorService.class);
	private final AccountProducerService producerService = mock(AccountProducerService.class);
	private AccountPageController controller;

	@BeforeEach
	void setUp() {
		controller = new AccountPageController(accountService, generatorService, producerService);
	}

	@Test
	void rootAndFaviconRedirectToTheirCanonicalPages() {
		assertThat(controller.home()).isEqualTo("redirect:/accounts");
		assertThat(controller.favicon()).isEqualTo("redirect:/favicon.svg");
	}

	@Test
	void dashboardDisplaysCountsAndOptionalActionResults() {
		EnumMap<AccountStatus, Long> counts = new EnumMap<>(AccountStatus.class);
		for (AccountStatus status : AccountStatus.values()) {
			counts.put(status, status == AccountStatus.ACTIVE ? 4L : 0L);
		}
		when(accountService.getStatusCounts()).thenReturn(counts);
		when(accountService.countAll()).thenReturn(4L);
		ExtendedModelMap model = new ExtendedModelMap();

		assertThat(controller.dashboard(3, 5, null, null, 1, model)).isEqualTo("accounts/dashboard");
		assertThat(model.get("totalAccounts")).isEqualTo(4L);
		assertThat(model.get("activeAccounts")).isEqualTo(4L);
		assertThat(model.get("pendingAccounts")).isEqualTo(0L);
		assertThat(model.get("chartValues")).isEqualTo("4,0,0,0,0,0");
		assertThat(model.get("generatedCount")).isEqualTo(3);
		assertThat(model.get("requestedCount")).isEqualTo(5);
		assertThat(model.get("accountDeleted")).isEqualTo(true);

		ExtendedModelMap noActionModel = new ExtendedModelMap();
		controller.dashboard(null, 5, null, null, null, noActionModel);
		assertThat(noActionModel.containsAttribute("generatedCount")).isFalse();
		assertThat(noActionModel.get("accountDeleted")).isEqualTo(false);
	}

	@Test
	void browseAndStatusPagesNormalizeNegativePageNumbersAndShowEmptyState() {
		Page<AccountDto> empty = Page.empty();
		when(accountService.search(eq(AccountType.SAVINGS), eq(AccountStatus.ACTIVE), any(Pageable.class)))
				.thenReturn(empty);
		when(accountService.search(eq(null), eq(AccountStatus.CLOSED), any(Pageable.class)))
				.thenReturn(empty);
		ExtendedModelMap browseModel = new ExtendedModelMap();

		assertThat(controller.browseAccounts(AccountType.SAVINGS, AccountStatus.ACTIVE, -4, browseModel))
				.isEqualTo("accounts/results");
		assertThat(browseModel.get("error")).isEqualTo("No accounts match the selected filters.");
		assertThat(browseModel.get("browseAccounts")).isEqualTo(true);

		ExtendedModelMap statusModel = new ExtendedModelMap();
		assertThat(controller.accountsByStatus(AccountStatus.CLOSED, -2, statusModel)).isEqualTo("accounts/results");
		assertThat(statusModel.get("error")).isEqualTo("No accounts currently have the CLOSED status.");
		assertThat(statusModel.get("browseAccounts")).isEqualTo(false);
	}

	@Test
	void resultPagesProvideAccountsAndOmitEmptyMessageWhenMatchesExist() {
		AccountDto dto = account("id-1", "ACCT-000000001");
		Page<AccountDto> page = new PageImpl<>(List.of(dto));
		when(accountService.search(eq(null), eq(AccountStatus.ACTIVE), any(Pageable.class))).thenReturn(page);

		ExtendedModelMap model = new ExtendedModelMap();
		controller.accountsByStatus(AccountStatus.ACTIVE, 0, model);
		assertThat(model.get("accounts")).isEqualTo(List.of(dto));
		assertThat(model.containsAttribute("error")).isFalse();
	}

	@Test
	void createAndGenerateFormsPopulateDefaults() {
		AccountDto preview = account("preview", "ACCT-000000000");
		when(generatorService.generateAccountPreview()).thenReturn(preview);
		ExtendedModelMap createModel = new ExtendedModelMap();
		assertThat(controller.createForm(true, createModel)).isEqualTo("accounts/create");
		assertThat(createModel.get("published")).isEqualTo(true);
		assertThat(createModel.get("editing")).isEqualTo(false);
		assertThat(((AccountCreationDto) createModel.get("accountForm")).getCustomerId())
				.isEqualTo(preview.customerId());
		assertThat(createModel.get("accountTypes")).isEqualTo(AccountType.values());

		ExtendedModelMap generateModel = new ExtendedModelMap();
		assertThat(controller.generateAccountsForm(generateModel)).isEqualTo("accounts/generate");
		assertThat(((AccountGenerationDto) generateModel.get("generationForm")).getCount()).isEqualTo(10);
	}

	@Test
	void generationPostReturnsValidationViewOrPersistsGeneratedBatch() {
		AccountGenerationDto form = new AccountGenerationDto();
		form.setCount(2);
		var invalid = new BeanPropertyBindingResult(form, "generationForm");
		invalid.rejectValue("count", "invalid");
		assertThat(controller.generateAndSaveAccounts(form, invalid)).isEqualTo("accounts/generate");
		verify(generatorService, never()).generateAccounts(2);

		when(generatorService.generateAccounts(2)).thenReturn(List.of(
				account("id-1", "ACCT-000000001"), account("id-2", "ACCT-000000002")));
		when(accountService.saveAllIfAbsent(any())).thenReturn(1);
		assertThat(controller.generateAndSaveAccounts(
				form, new BeanPropertyBindingResult(form, "generationForm")))
				.isEqualTo("redirect:/accounts?generated=1&requested=2");
	}

	@Test
	void createPostRejectsFutureOpenedDateAndPublishesValidAccount() {
		AccountCreationDto futureForm = validForm();
		futureForm.setOpenedDate(LocalDate.now().plusDays(1));
		var invalid = new BeanPropertyBindingResult(futureForm, "accountForm");
		ExtendedModelMap errorModel = new ExtendedModelMap();
		assertThat(controller.createAccount(futureForm, invalid, errorModel)).isEqualTo("accounts/create");
		assertThat(invalid.hasFieldErrors("openedDate")).isTrue();
		assertThat(errorModel.get("editing")).isEqualTo(false);
		verify(producerService, never()).sendAccountDtoMessage(any());

		AccountCreationDto form = validForm();
		when(generatorService.nextAccountNumber()).thenReturn("ACCT-000000123");
		assertThat(controller.createAccount(
				form, new BeanPropertyBindingResult(form, "accountForm"), new ExtendedModelMap()))
				.isEqualTo("redirect:/accounts/new?published=true");
		var captor = org.mockito.ArgumentCaptor.forClass(AccountDto.class);
		verify(producerService).sendAccountDtoMessage(captor.capture());
		assertThat(captor.getValue().accountHolderName()).isEqualTo("Test Account");
		assertThat(captor.getValue().currency()).isEqualTo("USD");
		assertThat(captor.getValue().accountNumber()).isEqualTo("ACCT-000000123");
		assertThat(captor.getValue().closedDate()).isNull();
	}

	@Test
	void createPostShowsSafeErrorWhenKafkaPublishFails() {
		AccountCreationDto form = validForm();
		when(generatorService.nextAccountNumber()).thenReturn("ACCT-000000123");
		doThrow(new KafkaPublishException("broker unavailable"))
				.when(producerService).sendAccountDtoMessage(any(AccountDto.class));
		ExtendedModelMap model = new ExtendedModelMap();

		assertThat(controller.createAccount(form, new BeanPropertyBindingResult(form, "accountForm"), model))
				.isEqualTo("accounts/create");
		assertThat(model.get("saveError")).isEqualTo("The account could not be published. Please try again.");
		assertThat(model.get("editing")).isEqualTo(false);
	}

	@Test
	void editFormHandlesMissingAndExistingAccounts() {
		HttpServletResponse response = mock(HttpServletResponse.class);
		when(accountService.getById("missing")).thenReturn(Optional.empty());
		ExtendedModelMap missingModel = new ExtendedModelMap();
		assertThat(controller.editAccountForm("missing", missingModel, response)).isEqualTo("accounts/not-found");
		verify(response).setStatus(HttpServletResponse.SC_NOT_FOUND);

		AccountDto dto = account("id-1", "ACCT-000000001");
		when(accountService.getById("id-1")).thenReturn(Optional.of(dto));
		ExtendedModelMap existingModel = new ExtendedModelMap();
		assertThat(controller.editAccountForm("id-1", existingModel, response)).isEqualTo("accounts/create");
		assertThat(existingModel.get("editing")).isEqualTo(true);
		assertThat(existingModel.get("accountId")).isEqualTo("id-1");
	}

	@Test
	void updatePostHandlesMissingInvalidAndValidAccounts() {
		HttpServletResponse response = mock(HttpServletResponse.class);
		AccountCreationDto form = validForm();
		when(accountService.getById("missing")).thenReturn(Optional.empty());
		assertThat(controller.updateAccount(
				"missing", form, new BeanPropertyBindingResult(form, "accountForm"),
				new ExtendedModelMap(), response)).isEqualTo("accounts/not-found");

		AccountDto existing = account("id-1", "ACCT-000000001");
		when(accountService.getById("id-1")).thenReturn(Optional.of(existing));
		AccountCreationDto futureForm = validForm();
		futureForm.setOpenedDate(LocalDate.now().plusDays(1));
		var invalid = new BeanPropertyBindingResult(futureForm, "accountForm");
		ExtendedModelMap invalidModel = new ExtendedModelMap();
		assertThat(controller.updateAccount("id-1", futureForm, invalid, invalidModel, response))
				.isEqualTo("accounts/create");
		assertThat(invalid.hasFieldErrors("openedDate")).isTrue();
		assertThat(invalidModel.get("editing")).isEqualTo(true);
		verify(accountService, never()).save(any(AccountDto.class));

		AccountCreationDto updateForm = validForm();
		updateForm.setCustomerId("  CUSTOMER-2 ");
		updateForm.setAccountHolderName("  Updated Name ");
		updateForm.setCurrency("eur");
		updateForm.setStatus(AccountStatus.CLOSED);
		assertThat(controller.updateAccount(
				"id-1", updateForm, new BeanPropertyBindingResult(updateForm, "accountForm"),
				new ExtendedModelMap(), response)).isEqualTo("redirect:/accounts/view/id-1?updated");
		var saved = org.mockito.ArgumentCaptor.forClass(AccountDto.class);
		verify(accountService).save(saved.capture());
		assertThat(saved.getValue().customerId()).isEqualTo("CUSTOMER-2");
		assertThat(saved.getValue().accountHolderName()).isEqualTo("Updated Name");
		assertThat(saved.getValue().currency()).isEqualTo("EUR");
		assertThat(saved.getValue().closedDate()).isEqualTo(LocalDate.now(java.time.ZoneOffset.UTC));
		assertThat(saved.getValue().createdAt()).isEqualTo(existing.createdAt());
		assertThat(saved.getValue().updatedBy()).isEqualTo("WEB_UI");
	}

	@Test
	void deleteAndLookupPagesHandleFoundMissingAndInvalidValues() {
		HttpServletResponse response = mock(HttpServletResponse.class);
		ExtendedModelMap model = new ExtendedModelMap();
		when(accountService.softDelete("id-1")).thenReturn(true);
		assertThat(controller.deleteAccount("id-1", model, response)).isEqualTo("redirect:/accounts?deleted=1");
		when(accountService.softDelete("missing")).thenReturn(false);
		assertThat(controller.deleteAccount("missing", model, response)).isEqualTo("accounts/not-found");

		assertThat(controller.lookupForm()).isEqualTo("accounts/lookup");
		assertThat(controller.lookupResults(null, "value", model)).isEqualTo("accounts/results");
		assertThat(model.get("error")).isEqualTo("Choose a search type and enter a value.");
		assertThat(controller.lookupResults("unexpected", "value", model)).isEqualTo("accounts/results");
		assertThat(model.get("error")).isEqualTo("Choose a valid search type.");

		AccountDto dto = account("id-1", "ACCT-000000001");
		when(accountService.getById("id-1")).thenReturn(Optional.of(dto));
		when(accountService.getByAccountNumber("ACCT-000000001")).thenReturn(Optional.of(dto));
		assertThat(controller.lookupResults("accountId", "id-1", model))
				.isEqualTo("redirect:/accounts/view/id-1");
		assertThat(controller.lookupResults("accountNumber", "ACCT-000000001", model))
				.isEqualTo("redirect:/accounts/view/id-1");
		when(accountService.getById("unknown")).thenReturn(Optional.empty());
		assertThat(controller.lookupResults("accountId", "unknown", model)).isEqualTo("accounts/results");
		assertThat(model.get("error")).isEqualTo("No account matched that value.");

		when(accountService.getByCustomerId("customer")).thenReturn(List.of(dto));
		assertThat(controller.lookupResults("customerId", "customer", model)).isEqualTo("accounts/results");
		assertThat(model.get("accounts")).isEqualTo(List.of(dto));
		when(accountService.getByCustomerId("empty")).thenReturn(List.of());
		controller.lookupResults("customerId", "empty", model);
		assertThat(model.get("error")).isEqualTo("No accounts were found for that customer.");
	}

	@Test
	void accountDetailsShowsFlashFlagsOrNotFoundStatus() {
		HttpServletResponse response = mock(HttpServletResponse.class);
		AccountDto dto = account("id-1", "ACCT-000000001");
		when(accountService.getById("id-1")).thenReturn(Optional.of(dto));
		ExtendedModelMap model = new ExtendedModelMap();

		assertThat(controller.accountDetails("id-1", "true", null, model, response)).isEqualTo("accounts/details");
		assertThat(model.get("account")).isEqualTo(dto);
		assertThat(model.get("created")).isEqualTo(true);
		assertThat(model.get("updated")).isEqualTo(false);

		when(accountService.getById("missing")).thenReturn(Optional.empty());
		assertThat(controller.accountDetails("missing", null, null, model, response)).isEqualTo("accounts/not-found");
		verify(response).setStatus(HttpServletResponse.SC_NOT_FOUND);
	}

	private static AccountCreationDto validForm() {
		AccountCreationDto form = new AccountCreationDto();
		form.setSubmissionId("submission-1");
		form.setCustomerId("CUSTOMER-1");
		form.setAccountHolderName("Test Account");
		form.setAccountType(AccountType.SAVINGS);
		form.setStatus(AccountStatus.ACTIVE);
		form.setCurrency("USD");
		form.setBalance(new BigDecimal("125.50"));
		form.setAvailableBalance(new BigDecimal("125.50"));
		form.setOverdraftLimit(BigDecimal.ZERO);
		form.setInterestRate(new BigDecimal("2.50"));
		form.setOpenedDate(LocalDate.of(2020, 1, 1));
		form.setBranchCode("BR1234");
		form.setBankCode("BANKUS33");
		form.setIban("DE89370400440532013000");
		form.setEmail("test@example.com");
		form.setPhoneNumber("+12025550123");
		return form;
	}
}
