package org.example.service_1.dto;

import lombok.Data;
import java.time.LocalDateTime;
import java.util.List;

@Data
public class AppealDetails {
    private String appealId;
    private String clientId;
    private String category;
    private String subCategory;
    private String priority;
    private List<String> tags;
    private String assignedTo;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
    private String status;
    private String resolution;
    private Boolean isUrgent;
    private Integer satisfactionScore;
}

