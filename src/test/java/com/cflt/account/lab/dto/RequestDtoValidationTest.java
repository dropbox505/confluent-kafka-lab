package com.cflt.account.lab.dto;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.AccountType;
import com.cflt.account.lab.enums.AuditEventCategory;
import com.cflt.account.lab.enums.NotificationChannel;
import com.cflt.account.lab.enums.NotificationEventType;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class RequestDtoValidationTest {

	private static jakarta.validation.ValidatorFactory validatorFactory;
	private static Validator validator;

	@BeforeAll
	static void createValidator() {
		validatorFactory = Validation.buildDefaultValidatorFactory();
		validator = validatorFactory.getValidator();
	}

	@AfterAll
	static void closeValidator() {
		validatorFactory.close();
	}

	@Test
	void validatesGenerationCountBounds() {
		AccountGenerationDto form = new AccountGenerationDto();
		assertThat(validator.validate(form)).isEmpty();
		form.setCount(0);
		assertThat(validator.validate(form)).isNotEmpty();
		form.setCount(1_001);
		assertThat(validator.validate(form)).isNotEmpty();
		form.setCount(null);
		assertThat(validator.validate(form)).isNotEmpty();
		form.setCount(1);
		assertThat(validator.validate(form)).isEmpty();
	}

	@Test
	void validatesSingleNotificationContentAndLength() {
		assertThat(validator.validate(new NotificationRequest("ready"))).isEmpty();
		assertThat(validator.validate(new NotificationRequest(" "))).isNotEmpty();
		assertThat(validator.validate(new NotificationRequest("x".repeat(1_001)))).isNotEmpty();
	}

	// ── AccountCreationDto ──────────────────────────────────────────────────

	@Test
	void accountCreationDto_validFormPassesValidation() {
		AccountCreationDto form = validCreationDto();
		assertThat(validator.validate(form)).isEmpty();
	}

	@Test
	void accountCreationDto_rejectsBlankRequiredStringFields() {
		AccountCreationDto form = validCreationDto();
		form.setSubmissionId(" ");
		assertThat(validator.validate(form)).isNotEmpty();

		form = validCreationDto();
		form.setCustomerId("");
		assertThat(validator.validate(form)).isNotEmpty();

		form = validCreationDto();
		form.setAccountHolderName(null);
		assertThat(validator.validate(form)).isNotEmpty();
	}

	@Test
	void accountCreationDto_rejectsNullEnumFields() {
		AccountCreationDto form = validCreationDto();
		form.setAccountType(null);
		assertThat(validator.validate(form)).isNotEmpty();

		form = validCreationDto();
		form.setStatus(null);
		assertThat(validator.validate(form)).isNotEmpty();
	}

	@Test
	void accountCreationDto_rejectsCurrencyNot3Chars() {
		AccountCreationDto form = validCreationDto();
		form.setCurrency("US");
		assertThat(validator.validate(form)).isNotEmpty();

		form = validCreationDto();
		form.setCurrency("USDD");
		assertThat(validator.validate(form)).isNotEmpty();

		form = validCreationDto();
		form.setCurrency("USD");
		assertThat(validator.validate(form)).isEmpty();
	}

	@Test
	void accountCreationDto_rejectsNegativeAndNullDecimalFields() {
		AccountCreationDto form = validCreationDto();
		form.setBalance(new BigDecimal("-0.01"));
		assertThat(validator.validate(form)).isNotEmpty();

		form = validCreationDto();
		form.setAvailableBalance(null);
		assertThat(validator.validate(form)).isNotEmpty();

		form = validCreationDto();
		form.setOverdraftLimit(new BigDecimal("-1.00"));
		assertThat(validator.validate(form)).isNotEmpty();

		form = validCreationDto();
		form.setInterestRate(null);
		assertThat(validator.validate(form)).isNotEmpty();
	}

	@Test
	void accountCreationDto_rejectsNullOpenedDate() {
		AccountCreationDto form = validCreationDto();
		form.setOpenedDate(null);
		assertThat(validator.validate(form)).isNotEmpty();
	}

	@Test
	void accountCreationDto_rejectsInvalidEmailFormat() {
		AccountCreationDto form = validCreationDto();
		form.setEmail("not-an-email");
		assertThat(validator.validate(form)).isNotEmpty();

		form = validCreationDto();
		form.setEmail(null);
		assertThat(validator.validate(form)).isEmpty();
	}

	@Test
	void accountCreationDto_rejectsFieldsExceedingMaxSize() {
		AccountCreationDto form = validCreationDto();
		form.setSubmissionId("x".repeat(65));
		assertThat(validator.validate(form)).isNotEmpty();

		form = validCreationDto();
		form.setCustomerId("x".repeat(31));
		assertThat(validator.validate(form)).isNotEmpty();

		form = validCreationDto();
		form.setAccountHolderName("x".repeat(201));
		assertThat(validator.validate(form)).isNotEmpty();

		form = validCreationDto();
		form.setIban("x".repeat(35));
		assertThat(validator.validate(form)).isNotEmpty();
	}

	@Test
	void accountCreationDto_fromGeneratedAccountPopulatesAllFields() {
		var dto = new com.cflt.account.lab.dto.AccountDto(
				"id-1", "ACCT-000000001", "CUST-001", "Alice",
				AccountType.SAVINGS, AccountStatus.ACTIVE, "USD",
				BigDecimal.TEN, BigDecimal.TEN, BigDecimal.ZERO, new BigDecimal("2.50"),
				"BR001", "BANKUS33", "DE89370400440532013000",
				"alice@example.com", "+1-555-0001",
				LocalDate.of(2020, 1, 1), null,
				Instant.now(), Instant.now(), null, "SYS", "SYS");

		AccountCreationDto form = AccountCreationDto.fromGeneratedAccount(dto);

		assertThat(form.getSubmissionId()).isNotBlank();
		assertThat(form.getCustomerId()).isEqualTo("CUST-001");
		assertThat(form.getAccountHolderName()).isEqualTo("Alice");
		assertThat(form.getAccountType()).isEqualTo(AccountType.SAVINGS);
		assertThat(form.getStatus()).isEqualTo(AccountStatus.ACTIVE);
		assertThat(form.getCurrency()).isEqualTo("USD");
		assertThat(form.getEmail()).isEqualTo("alice@example.com");
		assertThat(validator.validate(form)).isEmpty();
	}

	// ── NotificationEvent ──────────────────────────────────────────────────

	@Test
	void notificationEvent_validRecordPassesValidation() {
		assertThat(validator.validate(validNotificationEvent())).isEmpty();
	}

	@Test
	void notificationEvent_rejectsBlankRequiredIds() {
		assertThat(validator.validate(new NotificationEvent(
				" ", "corr-1", NotificationEventType.ACCOUNT_ACTIVE,
				"acct-1", "ACCT-001", "CUST-1",
				"a@b.com", "Alice", null,
				NotificationChannel.EMAIL, Instant.now(), Map.of()))).isNotEmpty();

		assertThat(validator.validate(new NotificationEvent(
				"evt-1", null, NotificationEventType.ACCOUNT_ACTIVE,
				"acct-1", "ACCT-001", "CUST-1",
				"a@b.com", "Alice", null,
				NotificationChannel.EMAIL, Instant.now(), Map.of()))).isNotEmpty();

		assertThat(validator.validate(new NotificationEvent(
				"evt-1", "corr-1", NotificationEventType.ACCOUNT_ACTIVE,
				" ", "ACCT-001", "CUST-1",
				"a@b.com", "Alice", null,
				NotificationChannel.EMAIL, Instant.now(), Map.of()))).isNotEmpty();
	}

	@Test
	void notificationEvent_rejectsNullEnumAndTimestamp() {
		assertThat(validator.validate(new NotificationEvent(
				"evt-1", "corr-1", null,
				"acct-1", "ACCT-001", "CUST-1",
				"a@b.com", "Alice", null,
				NotificationChannel.EMAIL, Instant.now(), Map.of()))).isNotEmpty();

		assertThat(validator.validate(new NotificationEvent(
				"evt-1", "corr-1", NotificationEventType.ACCOUNT_ACTIVE,
				"acct-1", "ACCT-001", "CUST-1",
				"a@b.com", "Alice", null,
				null, Instant.now(), Map.of()))).isNotEmpty();

		assertThat(validator.validate(new NotificationEvent(
				"evt-1", "corr-1", NotificationEventType.ACCOUNT_ACTIVE,
				"acct-1", "ACCT-001", "CUST-1",
				"a@b.com", "Alice", null,
				NotificationChannel.EMAIL, null, Map.of()))).isNotEmpty();
	}

	@Test
	void notificationEvent_rejectsInvalidRecipientEmail() {
		assertThat(validator.validate(new NotificationEvent(
				"evt-1", "corr-1", NotificationEventType.ACCOUNT_ACTIVE,
				"acct-1", "ACCT-001", "CUST-1",
				"not-an-email", "Alice", null,
				NotificationChannel.EMAIL, Instant.now(), Map.of()))).isNotEmpty();
	}

	@Test
	void notificationEvent_rejectsIdsExceedingMaxSize() {
		assertThat(validator.validate(new NotificationEvent(
				"e".repeat(37), "corr-1", NotificationEventType.ACCOUNT_ACTIVE,
				"acct-1", "ACCT-001", "CUST-1",
				null, "Alice", null,
				NotificationChannel.EMAIL, Instant.now(), Map.of()))).isNotEmpty();

		assertThat(validator.validate(new NotificationEvent(
				"evt-1", "corr-1", NotificationEventType.ACCOUNT_ACTIVE,
				"acct-1", "A".repeat(31), "CUST-1",
				null, "Alice", null,
				NotificationChannel.EMAIL, Instant.now(), Map.of()))).isNotEmpty();
	}

	@Test
	void notificationEvent_optionalFieldsNullAreValid() {
		assertThat(validator.validate(new NotificationEvent(
				"evt-1", "corr-1", NotificationEventType.ACCOUNT_ACTIVE,
				"acct-1", "ACCT-001", "CUST-1",
				null, null, null,
				NotificationChannel.PUSH, Instant.now(), null))).isEmpty();
	}

	// ── AuditEvent ────────────────────────────────────────────────────────

	@Test
	void auditEvent_validRecordPassesValidation() {
		assertThat(validator.validate(validAuditEvent())).isEmpty();
	}

	@Test
	void auditEvent_rejectsBlankRequiredFields() {
		assertThat(validator.validate(new AuditEvent(
				" ", "ACCOUNT_CREATED", AuditEventCategory.ACCOUNT,
				"corr-1", "summary", "actor", Instant.now(), null))).isNotEmpty();

		assertThat(validator.validate(new AuditEvent(
				"audit-1", null, AuditEventCategory.ACCOUNT,
				"corr-1", "summary", "actor", Instant.now(), null))).isNotEmpty();

		assertThat(validator.validate(new AuditEvent(
				"audit-1", "ACCOUNT_CREATED", AuditEventCategory.ACCOUNT,
				"corr-1", " ", "actor", Instant.now(), null))).isNotEmpty();

		assertThat(validator.validate(new AuditEvent(
				"audit-1", "ACCOUNT_CREATED", AuditEventCategory.ACCOUNT,
				"corr-1", "summary", "", Instant.now(), null))).isNotEmpty();
	}

	@Test
	void auditEvent_rejectsNullCategoryAndOccurredAt() {
		assertThat(validator.validate(new AuditEvent(
				"audit-1", "ACCOUNT_CREATED", null,
				"corr-1", "summary", "actor", Instant.now(), null))).isNotEmpty();

		assertThat(validator.validate(new AuditEvent(
				"audit-1", "ACCOUNT_CREATED", AuditEventCategory.ACCOUNT,
				"corr-1", "summary", "actor", null, null))).isNotEmpty();
	}

	@Test
	void auditEvent_rejectsFieldsExceedingMaxSize() {
		assertThat(validator.validate(new AuditEvent(
				"a".repeat(37), "ACCOUNT_CREATED", AuditEventCategory.ACCOUNT,
				null, "summary", "actor", Instant.now(), null))).isNotEmpty();

		assertThat(validator.validate(new AuditEvent(
				"audit-1", "E".repeat(101), AuditEventCategory.ACCOUNT,
				null, "summary", "actor", Instant.now(), null))).isNotEmpty();

		assertThat(validator.validate(new AuditEvent(
				"audit-1", "ACCOUNT_CREATED", AuditEventCategory.ACCOUNT,
				"C".repeat(37), "summary", "actor", Instant.now(), null))).isNotEmpty();
	}

	@Test
	void auditEvent_optionalCorrelationIdAndMetadataAreValid() {
		assertThat(validator.validate(new AuditEvent(
				"audit-1", "ACCOUNT_CREATED", AuditEventCategory.SYSTEM,
				null, "summary", "actor", Instant.now(), null))).isEmpty();
	}

	@Test
	void validatesBatchPresenceSizeAndEachMessage() {
		assertThat(validator.validate(new BatchMessageRequest(List.of("first", "second")))).isEmpty();
		assertThat(validator.validate(new BatchMessageRequest(List.of()))).isNotEmpty();
		assertThat(validator.validate(new BatchMessageRequest(java.util.Arrays.asList("valid", " ")))).isNotEmpty();
		assertThat(validator.validate(new BatchMessageRequest(null))).isNotEmpty();
		List<String> tooMany = new ArrayList<>();
		for (int index = 0; index < 101; index++) {
			tooMany.add("message-" + index);
		}
		assertThat(validator.validate(new BatchMessageRequest(tooMany))).isNotEmpty();
	}

	// ── Helpers ───────────────────────────────────────────────────────────

	private static AccountCreationDto validCreationDto() {
		AccountCreationDto form = new AccountCreationDto();
		form.setSubmissionId("sub-00000001");
		form.setCustomerId("CUST-001");
		form.setAccountHolderName("Alice");
		form.setAccountType(AccountType.SAVINGS);
		form.setStatus(AccountStatus.ACTIVE);
		form.setCurrency("USD");
		form.setBalance(new BigDecimal("100.00"));
		form.setAvailableBalance(new BigDecimal("100.00"));
		form.setOverdraftLimit(BigDecimal.ZERO);
		form.setInterestRate(new BigDecimal("2.50"));
		form.setOpenedDate(LocalDate.of(2020, 1, 1));
		return form;
	}

	private static NotificationEvent validNotificationEvent() {
		return new NotificationEvent(
				"evt-00000001", "corr-00000001", NotificationEventType.ACCOUNT_ACTIVE,
				"acct-00000001", "ACCT-000000001", "CUST-10000001",
				"alice@example.com", "Alice", null,
				NotificationChannel.EMAIL, java.time.Instant.now(), Map.of());
	}

	private static AuditEvent validAuditEvent() {
		return new AuditEvent(
				"audit-00000001", "ACCOUNT_CREATED", AuditEventCategory.ACCOUNT,
				"corr-00000001", "account created", "account-service",
				java.time.Instant.now(), null);
	}
}
