package com.cflt.account.lab.dto;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class ApiResponseTest {

	@Test
	void successOverloadsAndFailureCreateConsistentResponseEnvelope() {
		ApiResponse<String> success = ApiResponse.success("saved", "account-1");
		assertThat(success.isSuccess()).isTrue();
		assertThat(success.getMessage()).isEqualTo("saved");
		assertThat(success.getData()).isEqualTo("account-1");
		assertThat(success.getTimestamp()).isNotNull();

		ApiResponse<Object> messageOnly = ApiResponse.success("accepted");
		assertThat(messageOnly.isSuccess()).isTrue();
		assertThat(messageOnly.getData()).isNull();
		assertThat(messageOnly.getTimestamp()).isNotNull();

		ApiResponse<Object> failure = ApiResponse.failure("invalid");
		assertThat(failure.isSuccess()).isFalse();
		assertThat(failure.getMessage()).isEqualTo("invalid");
		assertThat(failure.getData()).isNull();
	}
}
