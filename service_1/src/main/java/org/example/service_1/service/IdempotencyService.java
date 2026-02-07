package org.example.service_1.service;
import jakarta.annotation.PostConstruct;
import org.apache.kafka.streams.state.KeyValueStore;
import org.springframework.stereotype.Service;
import java.time.LocalDateTime;

@Service
public class IdempotencyService {

    private static final String PROCESSED_PREFIX = "processed:";
    private KeyValueStore<String, String> processedEventsStore;

    @PostConstruct
    public void init() {
    }

    public boolean isDuplicate(String eventId) {
        String key = PROCESSED_PREFIX + eventId;
        return processedEventsStore.get(key) != null;
    }

    public void markAsProcessed(String eventId) {
        String key = PROCESSED_PREFIX + eventId;
        String value = LocalDateTime.now().toString();
        processedEventsStore.put(key, value);
    }

    public void markAsProcessed(String eventId, String reason) {
        String key = PROCESSED_PREFIX + eventId;
        String value = LocalDateTime.now().toString() + "|" + reason;
        processedEventsStore.put(key, value);
    }
}