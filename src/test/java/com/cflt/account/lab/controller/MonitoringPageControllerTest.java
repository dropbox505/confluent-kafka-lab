package com.cflt.account.lab.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import com.cflt.account.lab.dto.AccountDto;
import com.cflt.account.lab.entity.AccountEntity;
import com.cflt.account.lab.entity.ProcessedAccountEventEntity;
import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.AccountType;
import com.cflt.account.lab.kafka.monitor.MonitoringDashboardService;
import com.cflt.account.lab.repository.AccountRepository;
import com.cflt.account.lab.repository.DlqRetryRepository;
import com.cflt.account.lab.repository.DlqRetryRepository.DlqRetryDetail;
import com.cflt.account.lab.repository.ProcessedAccountEventRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.Pageable;
import org.springframework.ui.ExtendedModelMap;

class MonitoringPageControllerTest {

	private final MonitoringDashboardService dashboardService = mock(MonitoringDashboardService.class);
	private final AccountRepository accountRepository = mock(AccountRepository.class);
	private final ProcessedAccountEventRepository eventRepository = mock(ProcessedAccountEventRepository.class);
	private final DlqRetryRepository dlqRetryRepository = mock(DlqRetryRepository.class);
	private MonitoringPageController controller;

	@BeforeEach
	void setUp() {
		controller = new MonitoringPageController(
				dashboardService,
				accountRepository,
				eventRepository,
				dlqRetryRepository,
				new ObjectMapper().registerModule(new JavaTimeModule()));
	}

	@Test
	void providesAllPersistedEventFieldsAsJson() {
		UUID eventId = UUID.randomUUID();
		Instant occurredAt = Instant.parse("2026-12-05T10:00:00Z");
		Instant processedAt = Instant.parse("2026-12-05T10:00:01Z");
		ProcessedAccountEventEntity entity = mock(ProcessedAccountEventEntity.class);
		when(entity.getEventId()).thenReturn(eventId);
		when(entity.getEventType()).thenReturn("ACCOUNT_CREATED");
		when(entity.getAccountNumber()).thenReturn("****4321");
		when(entity.getCorrelationId()).thenReturn("corr-123");
		when(entity.getOccurredAt()).thenReturn(occurredAt);
		when(entity.getProcessedAt()).thenReturn(processedAt);
		AccountEntity account = mock(AccountEntity.class);
		when(account.getAccountNumber()).thenReturn("****4321");
		when(account.toDto()).thenReturn(new AccountDto(
				"account-id",
				"****4321",
				"customer-id",
				"Example Name",
				AccountType.SAVINGS,
				AccountStatus.ACTIVE,
				"USD",
				new BigDecimal("125.50"),
				new BigDecimal("125.50"),
				new BigDecimal("0.00"),
				new BigDecimal("2.50"),
				"BR001",
				"BANK001",
				"DE89370400440532013000",
				"example@example.com",
				"+10000000000",
				LocalDate.parse("2020-01-02"),
				null,
				occurredAt,
				processedAt,
				processedAt,
				"system",
				"system"));
		when(accountRepository.findByAccountNumberIn(any())).thenReturn(List.of(account));
		when(eventRepository.findAll(any(Pageable.class)))
				.thenReturn(new PageImpl<>(List.of(entity)));
		ExtendedModelMap model = new ExtendedModelMap();

		controller.events(false, 0, model);

		var eventPage = (PageImpl<MonitoringPageController.ProcessedEventView>) model.get("eventPage");
		String json = eventPage.getContent().get(0).json();
		assertThat(json)
				.contains(eventId.toString())
				.contains("ACCOUNT_CREATED")
				.contains("****4321")
				.contains("corr-123")
				.contains(occurredAt.toString())
				.contains(processedAt.toString());
		String accountJson = eventPage.getContent().get(0).accountJson();
		assertThat(accountJson)
				.contains("\"accountHolderName\"")
				.contains("Example Name")
				.contains("\"balance\"")
				.contains("125.50")
				.contains("\"iban\"")
				.contains("DE89370400440532013000");
	}

	@Test
	void formatsStoredDlqPayloadAndHeadersAsJson() {
		long id = 42L;
		byte[] payload = "{\"status\":\"INVALID\"}".getBytes(StandardCharsets.UTF_8);
		DlqRetryDetail record = new DlqRetryDetail(
				id,
				"event-42",
				"corr-42",
				"accounts-topic",
				0,
				17L,
				"accounts-topic.DLT",
				0,
				17L,
				"READY",
				1,
				3,
				1,
				null,
				"IllegalArgumentException",
				Instant.parse("2026-12-05T10:00:00Z"),
				payload,
				"{\"x-retry-count\":\"1\"}");
		when(dlqRetryRepository.findDetailById(id)).thenReturn(Optional.of(record));
		ExtendedModelMap model = new ExtendedModelMap();

		controller.dlqDetail(id, 0, model);

		MonitoringPageController.PayloadView json =
				(MonitoringPageController.PayloadView) model.get("payload");
		assertThat(json.format()).isEqualTo("JSON");
		assertThat(json.content()).contains("\"status\"").contains("\"INVALID\"");
		assertThat((String) model.get("headersJson"))
				.contains("\"x-retry-count\"")
				.contains("\"1\"");
	}

	@Test
	void preservesNonJsonDlqPayloadAsBase64() {
		byte[] payload = new byte[] {(byte) 0xff, 0x00};
		DlqRetryDetail record = new DlqRetryDetail(
				43L,
				"event-43",
				"corr-43",
				"accounts-topic",
				0,
				18L,
				"accounts-topic.DLT",
				0,
				18L,
				"QUARANTINED",
				0,
				3,
				0,
				null,
				"InvalidPayload",
				Instant.parse("2026-12-05T10:00:00Z"),
				payload,
				"{}");
		when(dlqRetryRepository.findDetailById(43L)).thenReturn(Optional.of(record));
		ExtendedModelMap model = new ExtendedModelMap();

		controller.dlqDetail(43L, 0, model);

		MonitoringPageController.PayloadView view =
				(MonitoringPageController.PayloadView) model.get("payload");
		assertThat(view.format()).contains("Base64");
		assertThat(view.content()).isEqualTo(Base64.getEncoder().encodeToString(payload));
	}
}
