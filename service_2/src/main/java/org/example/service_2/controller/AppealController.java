package org.example.service_2.controller;

import lombok.extern.slf4j.Slf4j;
import org.example.service_2.dto.AppealInfoResponse;
import org.example.service_2.service.AppealEnrichmentService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@Slf4j
@RestController
@RequestMapping("/api/v1/appeals")
public class AppealController {

    @Autowired
    private AppealEnrichmentService enrichmentService;

    @GetMapping("/{appealId}")
    public ResponseEntity<AppealInfoResponse> getAppealInfo(
            @PathVariable String appealId,
            @RequestHeader(value = "X-Client-ID", required = false) String clientId) {

        log.info("Received request for appeal ID: {}", appealId);

        try {
            AppealInfoResponse response = enrichmentService.getAppealInfo(appealId, clientId);

            if (response != null) {
                return ResponseEntity.ok(response);
            } else {
                return ResponseEntity.notFound().build();
            }
        } catch (Exception e) {
            log.error("Error processing request for appeal {}: {}", appealId, e.getMessage());
            return ResponseEntity.internalServerError().build();
        }
    }

    @PostMapping("/{appealId}/cache")
    public ResponseEntity<Void> updateCache(
            @PathVariable String appealId,
            @RequestBody AppealInfoResponse appealInfo) {

        log.info("Updating cache for appeal ID: {}", appealId);
        enrichmentService.updateCache(appealId, appealInfo);
        return ResponseEntity.ok().build();
    }
}

