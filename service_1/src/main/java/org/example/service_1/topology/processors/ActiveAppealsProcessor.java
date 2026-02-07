package org.example.service_1.topology.processors;

import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.WindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.example.service_1.dto.AppealEvent;
import org.example.service_1.dto.RuleViolation;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;

@Component
public class ActiveAppealsProcessor implements Processor<String, AppealEvent, String, RuleViolation> {

    private ProcessorContext<String, RuleViolation> context;
    private WindowStore<String, Integer> activeAppealsStore;
    private KeyValueStore<String, String> ruleViolationsStore;

    private static final String STORE_NAME = "active-appeals-store";
    private static final String VIOLATIONS_STORE_NAME = "rule-violations-store";
    private static final Duration LOOKBACK_PERIOD = Duration.ofHours(24);

    @Override
    public void init(ProcessorContext<String, RuleViolation> context) {
        this.context = context;
        this.activeAppealsStore = context.getStateStore(STORE_NAME);
        this.ruleViolationsStore = context.getStateStore(VIOLATIONS_STORE_NAME);
    }

    @Override
    public void process(Record<String, AppealEvent> record) {
        AppealEvent event = record.value();

        String storeKey = event.getClientId() + ":" + event.getCategory();
        long now = record.timestamp();
        long from = now - LOOKBACK_PERIOD.toMillis();

        try (WindowStoreIterator<Integer> iterator =
                     activeAppealsStore.fetch(
                             storeKey,
                             Instant.ofEpochMilli(from),
                             Instant.ofEpochMilli(now))) {

            int activeAppealsCount = 0;
            while (iterator.hasNext()) {
                activeAppealsCount += iterator.next().value;
            }

            if (activeAppealsCount > 0) {
                RuleViolation violation = new RuleViolation();
                violation.setRuleName("ACTIVE_APPEALS");
                violation.setAppealId(event.getAppealId());
                violation.setClientId(event.getClientId());
                violation.setMessage(
                        "Client has " + activeAppealsCount +
                                " active appeals in category " + event.getCategory()
                );

                ruleViolationsStore.put(
                        "violation:" + event.getEventId() + ":ACTIVE_APPEALS",
                        violation.getMessage()
                );

                context.forward(
                        new Record<>(record.key(), violation, record.timestamp())
                );
            }


        } catch (Exception e) {
            // fail-open → просто лог
            System.err.println("ActiveAppealsProcessor error: " + e.getMessage());
        }
    }


    @Override
    public void close() {
    }

    public void updateActiveAppeals(String clientId, String category,
                                    long timestamp, int delta) {
        String storeKey = String.format("%s:%s", clientId, category);

        WindowStoreIterator<Integer> iterator = activeAppealsStore.fetch(
                storeKey,
                Instant.ofEpochMilli(timestamp),
                Instant.ofEpochMilli(timestamp)
        );

        int currentValue = 0;
        if (iterator.hasNext()) {
            currentValue = iterator.next().value;
        }
        iterator.close();

        activeAppealsStore.put(storeKey, currentValue + delta, timestamp);
    }
}