package org.example.service_1.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.example.service_1.dto.AppealEvent;
import org.example.service_1.dto.ModerationResult;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.KafkaStreamsConfiguration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableKafka
@EnableKafkaStreams
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${kafka.topic.input}")
    private String inputTopic;

    @Value("${kafka.topic.output}")
    private String outputTopic;

    @Value("${kafka.topic.dlq}")
    private String dlqTopic;

    @Bean
    public NewTopic appealsInputTopic() {
        return TopicBuilder.name(inputTopic)
                .partitions(6)
                .replicas(1)
                .compact()
                .build();
    }

    @Bean
    public NewTopic appealsOutputTopic() {
        return TopicBuilder.name(outputTopic)
                .partitions(6)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic appealsDLQTopic() {
        return TopicBuilder.name(dlqTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }
    @Bean
    public JsonSerde<AppealEvent> appealEventSerde() {
        return new JsonSerde<>(AppealEvent.class);
    }

    @Bean
    public JsonSerde<ModerationResult> moderationResultSerde() {
        return new JsonSerde<>(ModerationResult.class);
    }
}
