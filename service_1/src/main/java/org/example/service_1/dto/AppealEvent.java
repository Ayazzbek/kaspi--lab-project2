package org.example.service_1.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

import java.time.LocalDateTime;

@Data
public class AppealEvent {
    @JsonProperty("eventId")
    private String eventId;

    @JsonProperty("appealId")
    private String appealId;

    @JsonProperty("clientId")
    private String clientId;

    @JsonProperty("category")
    private String category;

    @JsonProperty("topic")
    private String topic;

    @JsonProperty("description")
    private String description;

    @JsonProperty("timestamp")
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    private LocalDateTime timestamp;

    @JsonProperty("status")
    private String status;
}
