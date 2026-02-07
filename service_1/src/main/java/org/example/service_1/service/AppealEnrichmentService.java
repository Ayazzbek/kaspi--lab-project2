package org.example.service_1.service;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.retry.Retry;
import lombok.extern.slf4j.Slf4j;
import org.example.service_1.client.Service2Client;
import org.example.service_1.dto.AppealDetails;
import org.example.service_1.dto.AppealEvent;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;


@Slf4j
@Service
public class AppealEnrichmentService {

    @Autowired
    private Service2Client service2Client;

    @Autowired
    private CircuitBreaker circuitBreaker;

    private final Retry retry = Retry.ofDefaults("service2Retry");

    public AppealDetails enrichAppeal(AppealEvent appeal) {
        try {
            return circuitBreaker.executeSupplier(
                    () -> Retry.decorateSupplier(retry, () -> {
                        try {
                            return service2Client.getAppealDetails(appeal.getAppealId());
                        } catch (Exception e) {
                            log.error("Error calling Service-2 for appeal {}: {}",
                                    appeal.getAppealId(), e.getMessage());
                            throw new RuntimeException("Service-2 unavailable", e);
                        }
                    }).get()
            );
        } catch (Exception e) {
            log.error("Failed to enrich appeal {} after retries: {}",
                    appeal.getAppealId(), e.getMessage());

            AppealDetails fallback = new AppealDetails();
            fallback.setAppealId(appeal.getAppealId());
            fallback.setClientId(appeal.getClientId());
            fallback.setCategory(appeal.getCategory());
            return fallback;
        }
    }
}