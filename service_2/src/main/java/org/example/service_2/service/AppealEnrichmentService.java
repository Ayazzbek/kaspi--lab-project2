package org.example.service_2.service;

import lombok.extern.slf4j.Slf4j;
import org.example.service_2.controller.CacheService;
import org.example.service_2.dto.AppealInfoResponse;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Random;

@Slf4j
@Service
public class AppealEnrichmentService {

    @Autowired
    private CacheService cacheService;

    private final Random random = new Random();

    @Cacheable(value = "appealInfo", key = "#appealId")
    public AppealInfoResponse getAppealInfo(String appealId, String clientId) {
        log.info("Fetching appeal info from cache/database for ID: {}", appealId);

        // Здесь должна быть логика получения данных из базы данных
        // Сейчас используем заглушку для демонстрации

        try {
            // Имитация задержки базы данных
            Thread.sleep(50 + random.nextInt(50));

            AppealInfoResponse response = new AppealInfoResponse();
            response.setAppealId(appealId);
            response.setClientId(clientId != null ? clientId : "client-" + random.nextInt(1000));
            response.setCategory(randomCategory());
            response.setSubCategory("Sub-" + random.nextInt(10));
            response.setPriority(randomPriority());
            response.setTags(Arrays.asList("urgent", "technical", "vip"));
            response.setAssignedTo("agent-" + random.nextInt(100));
            response.setCreatedAt(LocalDateTime.now().minusHours(random.nextInt(72)));
            response.setUpdatedAt(LocalDateTime.now().minusMinutes(random.nextInt(120)));
            response.setStatus(randomStatus());
            response.setResolution(randomResolution());
            response.setIsUrgent(random.nextBoolean());
            response.setSatisfactionScore(random.nextInt(11));

            return response;

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Database query interrupted", e);
        }
    }

    public void updateCache(String appealId, AppealInfoResponse appealInfo) {
        cacheService.updateAppealInfo(appealId, appealInfo);
    }

    private String randomCategory() {
        String[] categories = {"TECH_SUPPORT", "BILLING", "COMPLAINT", "FEEDBACK", "ORDER"};
        return categories[random.nextInt(categories.length)];
    }

    private String randomPriority() {
        String[] priorities = {"LOW", "MEDIUM", "HIGH", "CRITICAL"};
        return priorities[random.nextInt(priorities.length)];
    }

    private String randomStatus() {
        String[] statuses = {"NEW", "IN_PROGRESS", "RESOLVED", "CLOSED", "ESCALATED"};
        return statuses[random.nextInt(statuses.length)];
    }

    private String randomResolution() {
        String[] resolutions = {"SOLVED", "REFUNDED", "ESCALATED", "DUPLICATE", "INVALID"};
        return resolutions[random.nextInt(resolutions.length)];
    }
}
