package org.example.service_1.topology.stores;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.state.*;
import org.apache.kafka.streams.Topology;
import org.example.service_1.dto.AppealDetails;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

@Component
public class StateStoreManager {

    private static final String PROCESSED_EVENTS_STORE = "processed-events-store";
    private static final String ACTIVE_APPEALS_STORE = "active-appeals-store";
    private static final String ENRICHMENT_CACHE_STORE = "enrichment-cache-store";
    private static final String RULE_VIOLATIONS_STORE = "rule-violations-store";

    private static final Duration ACTIVE_APPEALS_WINDOW_SIZE = Duration.ofHours(1);
    private static final Duration ACTIVE_APPEALS_RETENTION = Duration.ofHours(24);
    private static final Duration RULE_VIOLATIONS_RETENTION = Duration.ofDays(7);

    public void addStateStores(Topology topology) {
        topology.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(PROCESSED_EVENTS_STORE),
                        Serdes.String(),
                        Serdes.String()
                ).withLoggingEnabled(getDefaultChangelogConfig())
        );

        topology.addStateStore(
                Stores.windowStoreBuilder(
                        Stores.persistentWindowStore(
                                ACTIVE_APPEALS_STORE,
                                ACTIVE_APPEALS_RETENTION,
                                ACTIVE_APPEALS_WINDOW_SIZE,
                                false
                        ),
                        Serdes.String(),
                        Serdes.Integer()
                ).withLoggingEnabled(getDefaultChangelogConfig())
        );

        topology.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(ENRICHMENT_CACHE_STORE),
                        Serdes.String(),
                        new org.springframework.kafka.support.serializer.JsonSerde<>(AppealDetails.class)
                ).withLoggingEnabled(getDefaultChangelogConfig())
        );

        topology.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(RULE_VIOLATIONS_STORE),
                        Serdes.String(),
                        Serdes.String()
                ).withLoggingEnabled(getDefaultChangelogConfig())
        );
    }

    private Map<String, String> getDefaultChangelogConfig() {
        Map<String, String> config = new HashMap<>();
        config.put("retention.ms", "86400000"); // 24 часа
        config.put("cleanup.policy", "compact");
        return config;
    }

    public String createActiveAppealsKey(String clientId, String category) {
        return String.format("%s:%s", clientId, category);
    }

    public String createEnrichmentCacheKey(String appealId) {
        return String.format("enrichment:%s", appealId);
    }

    public String createRuleViolationKey(String eventId, String ruleName) {
        return String.format("violation:%s:%s", eventId, ruleName);
    }

    public Map<String, Object> getStoreConfigs() {
        Map<String, Object> configs = new HashMap<>();

        configs.put(PROCESSED_EVENTS_STORE + ".cleanup.policy", "compact,delete");
        configs.put(PROCESSED_EVENTS_STORE + ".retention.ms", 86400000L); // 24 часа

        configs.put(ACTIVE_APPEALS_STORE + ".window.size.ms", ACTIVE_APPEALS_WINDOW_SIZE.toMillis());
        configs.put(ACTIVE_APPEALS_STORE + ".retention.ms", ACTIVE_APPEALS_RETENTION.toMillis());

        configs.put(ENRICHMENT_CACHE_STORE + ".cleanup.policy", "compact");
        configs.put(ENRICHMENT_CACHE_STORE + ".retention.ms", 3600000L); // 1 час

        return configs;
    }

    public static class StoreMetrics {
        private final String storeName;
        private final long approximateNumEntries;
        private final long sizeInBytes;

        public StoreMetrics(String storeName, long approximateNumEntries, long sizeInBytes) {
            this.storeName = storeName;
            this.approximateNumEntries = approximateNumEntries;
            this.sizeInBytes = sizeInBytes;
        }

        public String getStoreName() { return storeName; }
        public long getApproximateNumEntries() { return approximateNumEntries; }
        public long getSizeInBytes() { return sizeInBytes; }
    }

    public Map<String, StoreMetrics> getStoreMetrics(
            KeyValueStore<String, String> processedEventsStore,
            WindowStore<String, Integer> activeAppealsStore,
            KeyValueStore<String, AppealDetails> enrichmentCacheStore,
            KeyValueStore<String, String> ruleViolationsStore) {

        Map<String, StoreMetrics> metrics = new HashMap<>();

        long processedEventsCount = 0;
        try {

            processedEventsCount = 0;
        } catch (Exception e) {

        }

        metrics.put(PROCESSED_EVENTS_STORE,
                new StoreMetrics(PROCESSED_EVENTS_STORE, processedEventsCount, 0));


        return metrics;
    }
}