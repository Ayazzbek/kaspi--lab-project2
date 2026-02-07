package org.example.service_1.dto;
import lombok.Data;

@Data
public class RuleViolation {
    private String ruleName;
    private String message;
    private String appealId;
    private String clientId;
}