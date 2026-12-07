package com.cflt.account.lab.controller;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import com.cflt.account.lab.dto.AccountDto;
import com.cflt.account.lab.entity.AccountEntity;
import com.cflt.account.lab.entity.ProcessedAccountEventEntity;
import com.cflt.account.lab.kafka.monitor.MonitoringDashboardService;
import com.cflt.account.lab.kafka.monitor.MonitoringDashboardService.DashboardMetrics;
import com.cflt.account.lab.repository.AccountRepository;
import com.cflt.account.lab.repository.DlqRetryRepository;
import com.cflt.account.lab.repository.DlqRetryRepository.DlqRetryDetail;
import com.cflt.account.lab.repository.DlqRetryRepository.DlqRetrySummary;
import com.cflt.account.lab.repository.ProcessedAccountEventRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.server.ResponseStatusException;

@Controller
public class MonitoringPageController {

	private static final int DETAIL_PAGE_SIZE = 25;

	private final MonitoringDashboardService monitoringDashboardService;
	private final AccountRepository accountRepository;
	private final ProcessedAccountEventRepository processedAccountEventRepository;
	private final DlqRetryRepository dlqRetryRepository;
	private final ObjectMapper objectMapper;

	public MonitoringPageController(
			MonitoringDashboardService monitoringDashboardService,
			AccountRepository accountRepository,
			ProcessedAccountEventRepository processedAccountEventRepository,
			DlqRetryRepository dlqRetryRepository,
			ObjectMapper objectMapper) {
		this.monitoringDashboardService = monitoringDashboardService;
		this.accountRepository = accountRepository;
		this.processedAccountEventRepository = processedAccountEventRepository;
		this.dlqRetryRepository = dlqRetryRepository;
		this.objectMapper = objectMapper;
	}

	@GetMapping("/monitoring")
	public String dashboard(Model model) {
		model.addAttribute("metrics", monitoringDashboardService.snapshot());
		return "monitoring/dashboard";
	}

	@GetMapping("/monitoring/events")
	public String events(
			@RequestParam(defaultValue = "false") boolean today,
			@RequestParam(defaultValue = "0") int page,
			Model model) {
		PageRequest pageRequest = PageRequest.of(
				Math.max(page, 0),
				DETAIL_PAGE_SIZE,
				Sort.by(Sort.Direction.DESC, "processedAt")
						.and(Sort.by(Sort.Direction.DESC, "eventId")));
		Instant startOfDay = LocalDate.now(ZoneOffset.UTC)
				.atStartOfDay(ZoneOffset.UTC)
				.toInstant();
		Page<ProcessedAccountEventEntity> eventPage = today
				? processedAccountEventRepository.findByProcessedAtGreaterThanEqual(startOfDay, pageRequest)
				: processedAccountEventRepository.findAll(pageRequest);
		List<String> accountNumbers = eventPage.getContent().stream()
				.map(ProcessedAccountEventEntity::getAccountNumber)
				.distinct()
				.toList();
		Map<String, AccountDto> accountsByNumber = accountNumbers.isEmpty()
				? Map.of()
				: accountRepository.findByAccountNumberIn(accountNumbers).stream()
						.collect(Collectors.toMap(AccountEntity::getAccountNumber, AccountEntity::toDto));
		model.addAttribute("eventPage", eventPage.map(
				event -> toEventView(event, accountsByNumber.get(event.getAccountNumber()))));
		model.addAttribute("today", today);
		return "monitoring/events";
	}

	@GetMapping("/monitoring/dlq")
	public String dlq(
			@RequestParam(defaultValue = "0") int page,
			Model model) {
		Page<DlqRetrySummary> dlqPage = dlqRetryRepository.findUnresolved(
				PageRequest.of(Math.max(page, 0), DETAIL_PAGE_SIZE));
		model.addAttribute("dlqPage", dlqPage);
		return "monitoring/dlq";
	}

	@GetMapping("/monitoring/dlq/{id}")
	public String dlqDetail(
			@PathVariable long id,
			@RequestParam(defaultValue = "0") int page,
			Model model) {
		DlqRetryDetail record = dlqRetryRepository.findDetailById(id)
				.orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "DLQ record not found"));
		model.addAttribute("record", record);
		model.addAttribute("payload", formatPayload(record.payload()));
		model.addAttribute("headersJson", prettyJsonText(
				record.headersJson(),
				"Unable to format stored DLQ headers"));
		model.addAttribute("returnPage", Math.max(page, 0));
		return "monitoring/dlq-detail";
	}

	@GetMapping(value = "/monitoring/metrics", produces = MediaType.APPLICATION_JSON_VALUE)
	@ResponseBody
	public DashboardMetrics metrics() {
		return monitoringDashboardService.snapshot();
	}

	private ProcessedEventView toEventView(ProcessedAccountEventEntity event, AccountDto account) {
		PersistedEventJson json = new PersistedEventJson(
				event.getEventId(),
				event.getEventType(),
				event.getAccountNumber(),
				event.getCorrelationId(),
				event.getOccurredAt(),
				event.getProcessedAt());
		return new ProcessedEventView(
				event.getEventId(),
				event.getEventType(),
				event.getOccurredAt(),
				event.getProcessedAt(),
				prettyJson(json, "Unable to format persisted account event"),
				account == null ? null : prettyJson(account, "Unable to format current account data"));
	}

	private String prettyJson(Object value, String errorMessage) {
		try {
			return objectMapper.writerWithDefaultPrettyPrinter()
					.without(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
					.writeValueAsString(value);
		} catch (JsonProcessingException ex) {
			throw new IllegalStateException(errorMessage, ex);
		}
	}

	private String prettyJsonText(String value, String errorMessage) {
		try {
			JsonNode json = objectMapper.readTree(value);
			return json == null ? "null" : prettyJson(json, errorMessage);
		} catch (JsonProcessingException ex) {
			throw new IllegalStateException(errorMessage, ex);
		}
	}

	private PayloadView formatPayload(byte[] payload) {
		try {
			String text = StandardCharsets.UTF_8.newDecoder()
					.onMalformedInput(CodingErrorAction.REPORT)
					.onUnmappableCharacter(CodingErrorAction.REPORT)
					.decode(ByteBuffer.wrap(payload))
					.toString();
			JsonNode json = objectMapper.readTree(text);
			if (json != null) {
				return new PayloadView(prettyJson(json, "Unable to format stored DLQ payload"), "JSON");
			}
			return new PayloadView(Base64.getEncoder().encodeToString(payload), "Empty JSON; raw bytes shown as Base64");
		} catch (CharacterCodingException | JsonProcessingException ex) {
			return new PayloadView(
					Base64.getEncoder().encodeToString(payload),
					"Payload is not valid UTF-8 JSON; original bytes shown as Base64");
		}
	}

	public record PersistedEventJson(
			UUID eventId,
			String eventType,
			String accountNumber,
			String correlationId,
			Instant occurredAt,
			Instant processedAt) {
	}

	public record ProcessedEventView(
			UUID eventId,
			String eventType,
			Instant occurredAt,
			Instant processedAt,
			String json,
			String accountJson) {
	}

	public record PayloadView(String content, String format) {
	}
}
