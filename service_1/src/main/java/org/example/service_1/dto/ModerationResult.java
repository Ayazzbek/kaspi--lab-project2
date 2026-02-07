package org.example.service_1.dto;

import lombok.Data;
import java.time.LocalDateTime;

@Data
public class ModerationResult {
    private String eventId;
    private String appealId;
    private String clientId;
    private String category;
    private Boolean passedModeration;
    private String decision;
    private String reason;
    private LocalDateTime moderationTime;
    private AppealDetails details;
}