package com.cflt.account.lab.controller;

import java.util.List;
import java.util.Map;

import org.springdoc.core.annotations.ParameterObject;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.cflt.account.lab.dto.AccountDto;
import jakarta.validation.Valid;
import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.AccountType;
import com.cflt.account.lab.kafka.account.AccountService;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;

@RestController
@RequestMapping("/api/accounts")
@Tag(name = "Accounts", description = "Account management and search operations")
public class AccountController {

    private final AccountService accountService;

    public AccountController(AccountService accountService) {
        this.accountService = accountService;
    }

    @PostMapping
    @Operation(summary = "Create or update an account")
    public ResponseEntity<AccountDto> save(@Valid @RequestBody AccountDto account) {
        boolean isNew = !accountService.getById(account.accountId()).isPresent();
        AccountDto saved = accountService.save(account);
        return ResponseEntity
                .status(isNew ? HttpStatus.CREATED : HttpStatus.OK)
                .header("Location", "/api/accounts/" + saved.accountId())
                .body(saved);
    }

    @PostMapping("/if-absent")
    @Operation(summary = "Create an account only if it does not already exist")
    public ResponseEntity<Map<String, Boolean>> saveIfAbsent(@Valid @RequestBody AccountDto account) {
        boolean inserted = accountService.saveIfAbsent(account);
        return ResponseEntity.status(inserted ? HttpStatus.CREATED : HttpStatus.CONFLICT)
                .body(Map.of("inserted", inserted));
    }

    @PostMapping("/batch-if-absent")
    @Operation(summary = "Create accounts that are not already present")
    public ResponseEntity<Map<String, Integer>> saveAllIfAbsent(@Valid @RequestBody List<AccountDto> accounts) {
        int inserted = accountService.saveAllIfAbsent(accounts);
        return ResponseEntity.ok(Map.of("inserted", inserted));
    }

    @PatchMapping("/{accountId}/status")
    @Operation(summary = "Update an account's status")
    public ResponseEntity<AccountDto> updateStatus(
            @PathVariable String accountId,
            @Valid @RequestBody UpdateStatusRequest request) {
        return accountService.updateStatus(accountId, request.status(), request.updatedBy())
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @GetMapping("/{accountId}")
    @Operation(summary = "Get an account by ID")
    public ResponseEntity<AccountDto> getById(@PathVariable String accountId) {
        return accountService.getById(accountId)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @GetMapping("/number/{accountNumber}")
    @Operation(summary = "Get an account by account number")
    public ResponseEntity<AccountDto> getByAccountNumber(@PathVariable String accountNumber) {
        return accountService.getByAccountNumber(accountNumber)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @GetMapping("/customer/{customerId}")
    @Operation(summary = "Get accounts for a customer")
    public ResponseEntity<List<AccountDto>> getByCustomerId(@PathVariable String customerId) {
        return ResponseEntity.ok(accountService.getByCustomerId(customerId));
    }

    @GetMapping
    @Operation(summary = "Search accounts with optional type and status filters")
    public ResponseEntity<Page<AccountDto>> search(
            @RequestParam(required = false) AccountType type,
            @RequestParam(required = false) AccountStatus status,
            @ParameterObject Pageable pageable) {
        return ResponseEntity.ok(accountService.search(type, status, pageable));
    }

    @GetMapping("/count")
    @Operation(summary = "Count all accounts")
    public ResponseEntity<Long> countAll() {
        return ResponseEntity.ok(accountService.countAll());
    }

    @GetMapping("/status-counts")
    @Operation(summary = "Count accounts grouped by status")
    public ResponseEntity<Map<AccountStatus, Long>> getStatusCounts() {
        return ResponseEntity.ok(accountService.getStatusCounts());
    }

    @GetMapping("/max-sequence")
    @Operation(summary = "Get the highest account-number sequence")
    public ResponseEntity<Long> getMaxAccountSequence() {
        return ResponseEntity.ok(accountService.getMaxAccountSequence());
    }


    public record UpdateStatusRequest(
            @NotNull AccountStatus status,
            @NotBlank @Size(max = 100) String updatedBy) {
    }
}
