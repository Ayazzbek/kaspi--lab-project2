package org.example.service_1.service;

import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.example.service_1.dto.AppealDetails;
import org.example.service_1.dto.AppealEvent;
import org.example.service_1.dto.RuleViolation;
import org.springframework.stereotype.Service;

import java.time.DayOfWeek;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.*;

@Slf4j
@Service
public class BusinessRulesService {

    private final Map<String, WorkingHours> categoryWorkingHours = new HashMap<>();

    @PostConstruct
    public void init() {
        categoryWorkingHours.put(
                "TECH_SUPPORT",
                new WorkingHours(LocalTime.of(9, 0), LocalTime.of(18, 0))
        );
        categoryWorkingHours.put(
                "BILLING",
                new WorkingHours(LocalTime.of(8, 0), LocalTime.of(20, 0))
        );
        categoryWorkingHours.put(
                "COMPLAINT",
                new WorkingHours(LocalTime.of(0, 0), LocalTime.of(23, 59))
        );
    }

    public RuleResult applyRules(AppealEvent appeal, AppealDetails details) {
        List<RuleViolation> violations = new ArrayList<>();

        if (hasActiveAppeals(appeal)) {
            violations.add(createViolation(
                    RuleType.ACTIVE_APPEALS,
                    "Client has active appeals in the same category",
                    appeal
            ));
        }

        if (!isWithinWorkingHours(appeal)) {
            violations.add(createViolation(
                    RuleType.WORKING_HOURS,
                    "Appeal received outside working hours for category: " + appeal.getCategory(),
                    appeal
            ));
        }

        if (!checkPriority(details)) {
            violations.add(createViolation(
                    RuleType.PRIORITY_CHECK,
                    "Appeal does not meet priority requirements",
                    appeal
            ));
        }

        if (!checkCategory(appeal, details)) {
            violations.add(createViolation(
                    RuleType.CATEGORY_VALIDATION,
                    "Invalid category or subcategory",
                    appeal
            ));
        }

        if (!checkClientRestrictions(details)) {
            violations.add(createViolation(
                    RuleType.CLIENT_RESTRICTIONS,
                    "Client has restrictions",
                    appeal
            ));
        }

        boolean autoApprove = checkAutoApprove(details);

        return new RuleResult(violations, autoApprove);
    }

    private boolean hasActiveAppeals(AppealEvent appeal) {

        return false;
    }

    private boolean isWithinWorkingHours(AppealEvent appeal) {
        WorkingHours hours = categoryWorkingHours.get(appeal.getCategory());

        if (hours == null) {
            return true;
        }

        LocalDateTime ts = appeal.getTimestamp();
        LocalTime time = ts.toLocalTime();

        boolean isWeekday =
                ts.getDayOfWeek() != DayOfWeek.SATURDAY &&
                        ts.getDayOfWeek() != DayOfWeek.SUNDAY;

        return isWeekday &&
                !time.isBefore(hours.start) &&
                !time.isAfter(hours.end);
    }

    private boolean checkPriority(AppealDetails details) {
        if (details == null) return true;

        if (Boolean.TRUE.equals(details.getIsUrgent())) {
            return true;
        }

        String priority = details.getPriority();
        return priority == null ||
                priority.equalsIgnoreCase("HIGH") ||
                priority.equalsIgnoreCase("CRITICAL");
    }

    private boolean checkCategory(AppealEvent appeal, AppealDetails details) {
        if (details == null) return true;
        return appeal.getCategory().equalsIgnoreCase(details.getCategory());
    }

    private boolean checkClientRestrictions(AppealDetails details) {
        if (details == null) return true;

        Integer score = details.getSatisfactionScore();
        return score == null || score >= 3;
    }

    private boolean checkAutoApprove(AppealDetails details) {
        if (details == null) return false;

        return Boolean.TRUE.equals(details.getIsUrgent()) ||
                "CRITICAL".equalsIgnoreCase(details.getPriority()) ||
                (details.getSatisfactionScore() != null &&
                        details.getSatisfactionScore() >= 9);
    }

    private RuleViolation createViolation(
            RuleType type,
            String message,
            AppealEvent appeal
    ) {
        RuleViolation violation = new RuleViolation();
        violation.setRuleName(type.name());
        violation.setMessage(message);
        violation.setAppealId(appeal.getAppealId());
        violation.setClientId(appeal.getClientId());
        return violation;
    }

    private static class WorkingHours {
        private final LocalTime start;
        private final LocalTime end;

        private WorkingHours(LocalTime start, LocalTime end) {
            this.start = start;
            this.end = end;
        }
    }

    public enum RuleType {
        ACTIVE_APPEALS,
        WORKING_HOURS,
        PRIORITY_CHECK,
        CATEGORY_VALIDATION,
        CLIENT_RESTRICTIONS
    }

    public static class RuleResult {
        private final List<RuleViolation> violations;
        private final boolean autoApprove;

        public RuleResult(List<RuleViolation> violations, boolean autoApprove) {
            this.violations = violations;
            this.autoApprove = autoApprove;
        }

        public boolean isPassed() {
            return violations.isEmpty() || autoApprove;
        }

        public List<RuleViolation> getViolations() {
            return violations;
        }

        public boolean isAutoApprove() {
            return autoApprove;
        }
    }
}
