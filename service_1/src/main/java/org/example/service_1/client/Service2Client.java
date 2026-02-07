package org.example.service_1.client;

import lombok.extern.slf4j.Slf4j;
import org.example.service_1.dto.AppealDetails;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

@Slf4j
@Component
public class Service2Client {

    @Value("${service2.url}")
    private String service2BaseUrl;

    @Autowired
    private RestTemplate restTemplate;

    @Cacheable(value = "appealDetails", key = "#appealId")
    public AppealDetails getAppealDetails(String appealId) {
        String url = service2BaseUrl + "/api/v1/appeals/" + appealId;

        log.info("Calling Service-2 for appeal: {}", appealId);

        try {
            ResponseEntity<AppealDetails> response = restTemplate.getForEntity(
                    url, AppealDetails.class);

            if (response.getStatusCode().is2xxSuccessful() && response.getBody() != null) {
                return response.getBody();
            } else {
                log.warn("Service-2 returned non-success status: {}", response.getStatusCode());
                return createFallbackDetails(appealId);
            }
        } catch (Exception e) {
            log.error("Error calling Service-2: {}", e.getMessage());
            throw new RuntimeException("Service-2 call failed", e);
        }
    }

    private AppealDetails createFallbackDetails(String appealId) {
        AppealDetails details = new AppealDetails();
        details.setAppealId(appealId);
        details.setStatus("UNKNOWN");
        return details;
    }
}

