package com.cflt.account.lab.controller;

import com.cflt.account.lab.entity.NotificationHistoryEntity;
import com.cflt.account.lab.enums.NotificationEventType;
import com.cflt.account.lab.enums.NotificationStatus;
import com.cflt.account.lab.repository.NotificationHistoryRepository;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.server.ResponseStatusException;

@Controller
@RequestMapping("/notifications")
public class NotificationPageController {

    private static final int PAGE_SIZE = 25;

    private final NotificationHistoryRepository notificationHistoryRepository;

    public NotificationPageController(NotificationHistoryRepository notificationHistoryRepository) {
        this.notificationHistoryRepository = notificationHistoryRepository;
    }

    @GetMapping
    public String history(
            @RequestParam(required = false) String status,
            @RequestParam(required = false) String eventType,
            @RequestParam(defaultValue = "0") int page,
            Model model) {

        PageRequest pageRequest = PageRequest.of(Math.max(page, 0), PAGE_SIZE);

        Page<NotificationHistoryEntity> notificationPage;
        if (status != null && !status.isBlank()) {
            try {
                NotificationStatus ns = NotificationStatus.valueOf(status.toUpperCase());
                notificationPage = notificationHistoryRepository.findByStatusOrderByProcessedAtDesc(ns, pageRequest);
            } catch (IllegalArgumentException ex) {
                notificationPage = notificationHistoryRepository.findByOrderByProcessedAtDesc(pageRequest);
                status = null;
            }
        } else if (eventType != null && !eventType.isBlank()) {
            try {
                NotificationEventType net = NotificationEventType.valueOf(eventType.toUpperCase());
                notificationPage = notificationHistoryRepository.findByEventTypeOrderByProcessedAtDesc(net, pageRequest);
            } catch (IllegalArgumentException ex) {
                notificationPage = notificationHistoryRepository.findByOrderByProcessedAtDesc(pageRequest);
                eventType = null;
            }
        } else {
            notificationPage = notificationHistoryRepository.findByOrderByProcessedAtDesc(pageRequest);
        }

        model.addAttribute("notificationPage", notificationPage);
        model.addAttribute("selectedStatus", status);
        model.addAttribute("selectedEventType", eventType);
        model.addAttribute("totalCount", notificationHistoryRepository.count());
        model.addAttribute("sentCount", notificationHistoryRepository.countByStatus(NotificationStatus.SENT));
        model.addAttribute("failedCount", notificationHistoryRepository.countByStatus(NotificationStatus.FAILED));
        model.addAttribute("pendingCount", notificationHistoryRepository.countByStatus(NotificationStatus.PENDING));
        model.addAttribute("eventTypes", NotificationEventType.values());
        model.addAttribute("statuses", NotificationStatus.values());

        return "notifications/history";
    }

    @GetMapping("/{eventId}")
    public String detail(@PathVariable String eventId, Model model) {
        NotificationHistoryEntity notification = notificationHistoryRepository.findByEventId(eventId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Notification not found"));
        model.addAttribute("notification", notification);
        return "notifications/detail";
    }
}
