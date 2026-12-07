package com.cflt.account.lab.controller;

import java.util.Arrays;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.server.ResponseStatusException;

import com.cflt.account.lab.entity.AuditLogEntity;
import com.cflt.account.lab.enums.AuditEventCategory;
import com.cflt.account.lab.repository.AuditLogRepository;

import lombok.RequiredArgsConstructor;

@Controller
@RequestMapping("/audit")
@RequiredArgsConstructor
public class AuditPageController {

    private static final int PAGE_SIZE = 20;

    private final AuditLogRepository auditLogRepository;

    @GetMapping
    public String auditLog(
            @RequestParam(required = false) String category,
            @RequestParam(required = false) String search,
            @RequestParam(defaultValue = "0") int page,
            Model model) {

        Pageable pageable = PageRequest.of(Math.max(0, page), PAGE_SIZE);
        AuditEventCategory categoryEnum = parseCategory(category);

        Page<AuditLogEntity> results;
        boolean hasSearch = search != null && !search.isBlank();

        if (categoryEnum != null && hasSearch) {
            results = auditLogRepository.findByCategoryAndEventTypeContainingIgnoreCaseOrderByOccurredAtDesc(
                    categoryEnum, search.trim(), pageable);
        } else if (categoryEnum != null) {
            results = auditLogRepository.findByCategoryOrderByOccurredAtDesc(categoryEnum, pageable);
        } else if (hasSearch) {
            results = auditLogRepository.findByEventTypeContainingIgnoreCaseOrderByOccurredAtDesc(
                    search.trim(), pageable);
        } else {
            results = auditLogRepository.findByOrderByOccurredAtDesc(pageable);
        }

        model.addAttribute("auditEvents",        results.getContent());
        model.addAttribute("totalCount",         auditLogRepository.count());
        model.addAttribute("accountCount",       auditLogRepository.countByCategory(AuditEventCategory.ACCOUNT));
        model.addAttribute("notificationCount",  auditLogRepository.countByCategory(AuditEventCategory.NOTIFICATION));
        model.addAttribute("systemCount",        auditLogRepository.countByCategory(AuditEventCategory.SYSTEM));
        model.addAttribute("selectedCategory",   category);
        model.addAttribute("search",             search);
        model.addAttribute("currentPage",        page);
        model.addAttribute("totalPages",         results.getTotalPages());
        model.addAttribute("hasNext",            results.hasNext());
        model.addAttribute("hasPrevious",        results.hasPrevious());
        model.addAttribute("categories",         Arrays.asList(AuditEventCategory.values()));
        return "audit/log";
    }

    @GetMapping("/{auditId}")
    public String auditDetail(@PathVariable String auditId, Model model) {
        AuditLogEntity audit = auditLogRepository.findByAuditId(auditId)
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.NOT_FOUND, "Audit record not found: " + auditId));
        model.addAttribute("audit", audit);
        return "audit/detail";
    }

    private static AuditEventCategory parseCategory(String value) {
        if (value == null || value.isBlank()) return null;
        try {
            return AuditEventCategory.valueOf(value.toUpperCase());
        } catch (IllegalArgumentException ignored) {
            return null;
        }
    }
}
