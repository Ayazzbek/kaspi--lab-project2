package org.example.service_2.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Data;

import java.io.Serializable;
import java.time.LocalDateTime;
import java.util.List;

/**
 * DTO для ответа сервиса обогащения обращений (Service-2)
 */
@Data
@JsonInclude(JsonInclude.Include.NON_NULL)
public class AppealInfoResponse implements Serializable {

    private static final long serialVersionUID = 1L;

    private String appealId;
    private String clientId;

    private String category;
    private String subCategory;

    private String priority;

    private List<String> tags;

    private String assignedTo;

    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    private LocalDateTime createdAt;

    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    private LocalDateTime updatedAt;

    private String status;
    private String resolution;

    private Boolean isUrgent;
    private Integer satisfactionScore;
}
