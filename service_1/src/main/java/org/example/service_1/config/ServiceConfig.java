package org.example.service_1.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.client.RestTemplate;
import java.time.Duration;

@Configuration
public class ServiceConfig {

    @Value("${service2.url}")
    private String service2Url;

    @Value("${service2.timeout}")
    private int service2Timeout;

    @Bean
    public RestTemplate restTemplate() {
        return new RestTemplate();
    }

    @Bean
    public Duration service2TimeoutDuration() {
        return Duration.ofMillis(service2Timeout);
    }
}