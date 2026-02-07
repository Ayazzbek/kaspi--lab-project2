package org.example.service_1.topology;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.processor.ProcessorContext;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.example.service_1.dto.AppealDetails;
import org.example.service_1.dto.AppealEvent;
import org.example.service_1.dto.ModerationResult;
import org.example.service_1.service.AppealEnrichmentService;
import org.example.service_1.service.BusinessRulesService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JsonSerde;


@Configuration
public class AppealsTopology {

    @Value("${kafka.topic.input}")
    private String inputTopic;

    @Value("${kafka.topic.output}")
    private String outputTopic;

    @Value("${kafka.topic.dlq}")
    private String dlqTopic;

    @Autowired
    private JsonSerde<AppealEvent> appealEventSerde;

    @Autowired
    private JsonSerde<ModerationResult> moderationResultSerde;

    @Autowired
    private AppealEnrichmentService enrichmentService;

    @Autowired
    private BusinessRulesService rulesService;

    private static final String IDEMPOTENCY_STORE = "processed-events-store";

    @Bean
    public KStream<String, AppealEvent> appealsStream(StreamsBuilder builder) {

        builder.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(IDEMPOTENCY_STORE),
                        Serdes.String(),
                        Serdes.String()
                )
        );

        KStream<String, AppealEvent> input = builder.stream(
                inputTopic,
                Consumed.with(Serdes.String(), appealEventSerde)
        );

        KStream<String, AppealEvent>[] dedup = input.branch(
                (k, v) -> true,
                (k, v) -> false
        );

        KStream<String, AppealEvent> uniqueEvents =
                input.transformValues(
                        () -> new ValueTransformerWithKey<String, AppealEvent, AppealEvent>() {

                            private KeyValueStore<String, String> store;

                            @Override
                            public void init(ProcessorContext context) {
                                store = context.getStateStore(IDEMPOTENCY_STORE);
                            }

                            @Override
                            public AppealEvent transform(String readOnlyKey, AppealEvent value) {
                                if (store.get(value.getEventId()) != null) {
                                    return null;
                                }
                                store.put(value.getEventId(), "processed");
                                return value;
                            }

                            @Override
                            public void close() {}
                        },
                        IDEMPOTENCY_STORE
                ).filter((k, v) -> v != null);


        KStream<String, ModerationResult> processed =
                uniqueEvents.mapValues(value -> {
                    AppealDetails details = enrichmentService.enrichAppeal(value);

                    BusinessRulesService.RuleResult ruleResult =
                            rulesService.applyRules(value, details);

                    ModerationResult result = new ModerationResult();
                    result.setEventId(value.getEventId());
                    result.setAppealId(value.getAppealId());
                    result.setClientId(value.getClientId());
                    result.setCategory(value.getCategory());
                    result.setDetails(details);
                    result.setModerationTime(java.time.LocalDateTime.now());

                    if (ruleResult.isPassed()) {
                        result.setPassedModeration(true);
                        result.setDecision("ACCEPTED");
                        result.setReason("All rules passed");
                    } else {
                        result.setPassedModeration(false);
                        result.setDecision("REJECTED");
                        result.setReason("Business rules violation");
                    }

                    return result;
                });

        KStream<String, ModerationResult>[] resultBranches =
                processed.branch(
                        (k, v) -> v.getPassedModeration(),
                        (k, v) -> true
                );

        resultBranches[0].to(
                outputTopic,
                Produced.with(Serdes.String(), moderationResultSerde)
        );

        resultBranches[1]
                .mapValues(v -> v.getDetails()) // или исходный AppealEvent
                .to(dlqTopic, Produced.with(Serdes.String(), new JsonSerde<>(AppealDetails.class)));

        return input;
    }
}
