package com.cflt.account.lab.controller;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.nio.charset.StandardCharsets;
import java.util.stream.Collectors;

import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.validation.BindingResult;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;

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
import jakarta.validation.Valid;

@Controller
public class AccountPageController {

    private static final List<AccountStatus> CHART_STATUSES = List.of(
            AccountStatus.ACTIVE,
            AccountStatus.PENDING,
            AccountStatus.DORMANT,
            AccountStatus.FROZEN,
            AccountStatus.CLOSED,
            AccountStatus.SUSPENDED);
    
    private final AccountService accountService;
    private final AccountGeneratorService accountGeneratorService;
    private final AccountProducerService accountProducerService;

    public AccountPageController(
            AccountService accountService,
            AccountGeneratorService accountGeneratorService,
            AccountProducerService accountProducerService) {
        this.accountService = accountService;
        this.accountGeneratorService = accountGeneratorService;
        this.accountProducerService = accountProducerService;
    }

    @GetMapping("/")
    public String home() {
        return "redirect:/accounts";
    }

    @GetMapping("/favicon.ico")
    public String favicon() {
        return "redirect:/favicon.svg";
    }

    @GetMapping("/accounts")
    public String dashboard(
            @RequestParam(required = false) Integer generated,
            @RequestParam(required = false) Integer requested,
            @RequestParam(required = false) Integer published,
            @RequestParam(required = false) Integer failed,
            @RequestParam(required = false) Integer deleted,
            Model model) {
        var counts = accountService.getStatusCounts();
        List<StatusCount> statusCounts = CHART_STATUSES.stream()
                .map(status -> new StatusCount(status.name(), counts.get(status)))
                .toList();

        model.addAttribute("totalAccounts", accountService.countAll());
        model.addAttribute("activeAccounts", counts.get(AccountStatus.ACTIVE));
        model.addAttribute("pendingAccounts", counts.get(AccountStatus.PENDING));
        model.addAttribute("statusCounts", statusCounts);
        model.addAttribute("chartValues", statusCounts.stream()
                .map(status -> status.count().toString())
                .collect(Collectors.joining(",")));
        if (generated != null && requested != null) {
            model.addAttribute("generatedCount", generated);
            model.addAttribute("requestedCount", requested);
        }
        if (published != null && requested != null) {
            model.addAttribute("publishedCount", published);
            model.addAttribute("publishedRequested", requested);
            model.addAttribute("publishedFailed", failed != null ? failed : 0);
        }
        model.addAttribute("accountDeleted", deleted != null);
        return "accounts/dashboard";
    }

    @GetMapping("/accounts/search")
    public String browseAccounts(
            @RequestParam(required = false) AccountType type,
            @RequestParam(required = false) AccountStatus status,
            @RequestParam(defaultValue = "0") int page,
            Model model) {
        var accountPage = accountService.search(
                type,
                status,
                PageRequest.of(Math.max(page, 0), 25, Sort.by(Sort.Direction.DESC, "createdAt")));

        model.addAttribute("accounts", accountPage.getContent());
        model.addAttribute("accountPage", accountPage);
        model.addAttribute("type", type);
        model.addAttribute("status", status);
        model.addAttribute("accountTypes", AccountType.values());
        model.addAttribute("accountStatuses", AccountStatus.values());
        model.addAttribute("browseAccounts", true);
        if (accountPage.isEmpty()) {
            model.addAttribute("error", "No accounts match the selected filters.");
        }
        return "accounts/results";
    }

    @GetMapping("/accounts/status/{status}")
    public String accountsByStatus(
            @PathVariable AccountStatus status,
            @RequestParam(defaultValue = "0") int page,
            Model model) {
        var accountPage = accountService.search(
                null,
                status,
                PageRequest.of(Math.max(page, 0), 25, Sort.by(Sort.Direction.DESC, "createdAt")));

        model.addAttribute("accounts", accountPage.getContent());
        model.addAttribute("status", status);
        model.addAttribute("accountPage", accountPage);
        model.addAttribute("browseAccounts", false);
        if (accountPage.isEmpty()) {
            model.addAttribute("error", "No accounts currently have the " + status + " status.");
        }
        return "accounts/results";
    }

    @GetMapping("/accounts/new")
    public String createForm(
            @RequestParam(defaultValue = "false") boolean published,
            Model model) {
        model.addAttribute("accountForm",
                    AccountCreationDto.fromGeneratedAccount(accountGeneratorService.generateAccountPreview()));
        model.addAttribute("published", published);
        addCreateFormAttributes(model);
        return "accounts/create";
    }

    @GetMapping("/accounts/generate")
    public String generateAccountsForm(Model model) {
        model.addAttribute("generationForm", new AccountGenerationDto());
        return "accounts/generate";
    }

    @PostMapping("/accounts/generate")
    public String generateAndSaveAccounts(
            @Valid @ModelAttribute("generationForm") AccountGenerationDto form,
            BindingResult bindingResult) {
        if (bindingResult.hasErrors()) {
            return "accounts/generate";
        }

        int savedCount = accountService.saveAllIfAbsent(
                accountGeneratorService.generateAccounts(form.getCount()));
        return "redirect:/accounts?generated=" + savedCount + "&requested=" + form.getCount();
    }

    @PostMapping("/accounts/generate/publish")
    public String generateAndPublishToKafka(
            @Valid @ModelAttribute("generationForm") AccountGenerationDto form,
            BindingResult bindingResult) {
        if (bindingResult.hasErrors()) {
            return "accounts/generate";
        }

        List<AccountDto> accounts = accountGeneratorService.generateAccounts(form.getCount());
        int published = 0;
        int failed = 0;
        for (AccountDto account : accounts) {
            try {
                accountProducerService.sendAccountDtoMessage(account);
                published++;
            } catch (KafkaPublishException ex) {
                failed++;
            }
        }
        return "redirect:/accounts?published=" + published
                + "&requested=" + form.getCount()
                + "&failed=" + failed;
    }

    @PostMapping("/accounts/new")
    public String createAccount(
            @Valid @ModelAttribute("accountForm") AccountCreationDto form,
            BindingResult bindingResult,
            Model model) {
        validateOpenedDate(form, bindingResult);
        if (bindingResult.hasErrors()) {
            addCreateFormAttributes(model);
            return "accounts/create";
        }

        String accountId = UUID.nameUUIDFromBytes(
                form.getSubmissionId().getBytes(StandardCharsets.UTF_8)).toString();
        AccountDto account = toAccountDto(form, accountGeneratorService.nextAccountNumber(), accountId);
        try {
            accountProducerService.sendAccountDtoMessage(account);
            return "redirect:/accounts/new?published=true";
        } catch (KafkaPublishException ex) {
            model.addAttribute("saveError", "The account could not be published. Please try again.");
        }

        addCreateFormAttributes(model);
        return "accounts/create";
    }

    @GetMapping("/accounts/edit/{accountId}")
    public String editAccountForm(
            @PathVariable String accountId,
            Model model,
            HttpServletResponse response) {
        var account = accountService.getById(accountId);
        if (account.isEmpty()) {
            response.setStatus(HttpStatus.NOT_FOUND.value());
            model.addAttribute("accountId", accountId);
            return "accounts/not-found";
        }

        model.addAttribute("accountForm", AccountCreationDto.fromGeneratedAccount(account.get()));
        addEditFormAttributes(model, accountId);
        return "accounts/create";
    }

    @PostMapping("/accounts/edit/{accountId}")
    public String updateAccount(
            @PathVariable String accountId,
            @Valid @ModelAttribute("accountForm") AccountCreationDto form,
            BindingResult bindingResult,
            Model model,
            HttpServletResponse response) {
        var existing = accountService.getById(accountId);
        if (existing.isEmpty()) {
            response.setStatus(HttpStatus.NOT_FOUND.value());
            model.addAttribute("accountId", accountId);
            return "accounts/not-found";
        }

        validateOpenedDate(form, bindingResult);
        if (bindingResult.hasErrors()) {
            addEditFormAttributes(model, accountId);
            return "accounts/create";
        }

        accountService.save(toUpdatedAccountDto(form, existing.get()));
        return "redirect:/accounts/view/" + accountId + "?updated";
    }

    @PostMapping("/accounts/{accountId}/delete")
    public String deleteAccount(
            @PathVariable String accountId,
            Model model,
            HttpServletResponse response) {
        if (!accountService.softDelete(accountId)) {
            response.setStatus(HttpStatus.NOT_FOUND.value());
            model.addAttribute("accountId", accountId);
            return "accounts/not-found";
        }
        return "redirect:/accounts?deleted=1";
    }

    @GetMapping("/accounts/lookup")
    public String lookupForm() {
        return "accounts/lookup";
    }

    @GetMapping("/accounts/lookup/results")
    public String lookupResults(
            @RequestParam(required = false) String searchBy,
            @RequestParam(required = false) String value,
            Model model) {
        model.addAttribute("browseAccounts", false);
        if (searchBy == null || value == null || value.isBlank()) {
            model.addAttribute("error", "Choose a search type and enter a value.");
            model.addAttribute("accounts", List.of());
            return "accounts/results";
        }

        if ("accountId".equals(searchBy) || "accountNumber".equals(searchBy)) {
            var account = "accountId".equals(searchBy)
                    ? accountService.getById(value)
                    : accountService.getByAccountNumber(value);
            if (account.isPresent()) {
                return "redirect:/accounts/view/" + account.get().accountId();
            }
            model.addAttribute("error", "No account matched that value.");
            model.addAttribute("accounts", List.of());
            return "accounts/results";
        }

        if ("customerId".equals(searchBy)) {
            List<AccountDto> accounts = accountService.getByCustomerId(value);
            if (accounts.isEmpty()) {
                model.addAttribute("error", "No accounts were found for that customer.");
            }
            model.addAttribute("accounts", accounts);
            return "accounts/results";
        }

        model.addAttribute("error", "Choose a valid search type.");
        model.addAttribute("accounts", List.of());
        return "accounts/results";
    }

    @GetMapping("/accounts/view/{accountId}")
    public String accountDetails(
            @PathVariable String accountId,
            @RequestParam(required = false) String created,
            @RequestParam(required = false) String updated,
            Model model,
            HttpServletResponse response) {
        var account = accountService.getById(accountId);
        if (account.isEmpty()) {
            response.setStatus(HttpStatus.NOT_FOUND.value());
            model.addAttribute("accountId", accountId);
            return "accounts/not-found";
        }

        model.addAttribute("account", account.get());
        model.addAttribute("created", created != null);
        model.addAttribute("updated", updated != null);
        return "accounts/details";
    }

    private AccountDto toUpdatedAccountDto(AccountCreationDto form, AccountDto existing) {
        Instant now = Instant.now();
        LocalDate closedDate = form.getStatus() == AccountStatus.CLOSED
                ? LocalDate.now(ZoneOffset.UTC)
                : null;

        return new AccountDto(
                existing.accountId(),
                existing.accountNumber(),
                form.getCustomerId().trim(),
                form.getAccountHolderName().trim(),
                form.getAccountType(),
                form.getStatus(),
                form.getCurrency().trim().toUpperCase(Locale.ROOT),
                form.getBalance(),
                form.getAvailableBalance(),
                form.getOverdraftLimit(),
                form.getInterestRate(),
                form.getBranchCode(),
                form.getBankCode(),
                form.getIban(),
                form.getEmail(),
                form.getPhoneNumber(),
                form.getOpenedDate(),
                closedDate,
                existing.createdAt(),
                now,
                existing.lastTransactionAt(),
                existing.createdBy(),
                "WEB_UI");
    }

    private void validateOpenedDate(AccountCreationDto form, BindingResult bindingResult) {
        if (form.getOpenedDate() != null
                && form.getOpenedDate().isAfter(LocalDate.now(ZoneOffset.UTC))) {
            bindingResult.rejectValue("openedDate", "futureDate",
                    "Opened date cannot be in the future.");
        }
    }

    private void addEditFormAttributes(Model model, String accountId) {
        model.addAttribute("editing", true);
        model.addAttribute("accountId", accountId);
        addFormOptions(model);
    }

    private void addCreateFormAttributes(Model model) {
        model.addAttribute("editing", false);
        addFormOptions(model);
    }

    private AccountDto toAccountDto(AccountCreationDto form, String accountNumber, String accountId) {
        Instant now = Instant.now();
        LocalDate closedDate = form.getStatus() == AccountStatus.CLOSED
                ? LocalDate.now(ZoneOffset.UTC)
                : null;

        return new AccountDto(
                accountId,
                accountNumber,
                form.getCustomerId().trim(),
                form.getAccountHolderName().trim(),
                form.getAccountType(),
                form.getStatus(),
                form.getCurrency().trim().toUpperCase(Locale.ROOT),
                form.getBalance(),
                form.getAvailableBalance(),
                form.getOverdraftLimit(),
                form.getInterestRate(),
                form.getBranchCode(),
                form.getBankCode(),
                form.getIban(),
                form.getEmail(),
                form.getPhoneNumber(),
                form.getOpenedDate(),
                closedDate,
                now,
                now,
                null,
                "WEB_UI",
                "WEB_UI");
    }

    private void addFormOptions(Model model) {
        model.addAttribute("accountTypes", AccountType.values());
        model.addAttribute("accountStatuses", AccountStatus.values());
    }

    public record StatusCount(String name, Long count) {
    }
}
