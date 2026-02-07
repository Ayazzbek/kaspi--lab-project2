package org.example.service_1.service;

import lombok.extern.slf4j.Slf4j;
import org.example.service_1.dto.AppealDetails;
import org.example.service_1.dto.AppealEvent;
import org.example.service_1.dto.RuleViolation;
import org.example.service_1.topology.processors.ActiveAppealsProcessor;
import org.example.service_1.topology.processors.IdempotencyProcessor;
import org.example.service_1.topology.processors.WorkingHoursProcessor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Slf4j
@Service
public class RuleEngine {

    @Autowired
    private ActiveAppealsProcessor activeAppealsProcessor;

    @Autowired
    private WorkingHoursProcessor workingHoursProcessor;

    @Autowired
    private IdempotencyProcessor idempotencyProcessor;

    private final ExecutorService rulesExecutor = Executors.newFixedThreadPool(4);

    private final List<RuleConfig> ruleConfigs = new ArrayList<>();

    public RuleEngine() {
        initializeRuleConfigs();
    }

    public RuleResult applyRules(AppealEvent event, AppealDetails details) {
        List<RuleViolation> violations = new ArrayList<>();
        List<CompletableFuture<RuleCheckResult>> futures = new ArrayList<>();

        // Параллельная проверка правил
        for (RuleConfig ruleConfig : ruleConfigs) {
            if (ruleConfig.isEnabled()) {
                CompletableFuture<RuleCheckResult> future = CompletableFuture.supplyAsync(
                        () -> checkRule(ruleConfig, event, details),
                        rulesExecutor
                );
                futures.add(future);
            }
        }

        // Собираем результаты
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .thenAccept(v -> {
                    for (CompletableFuture<RuleCheckResult> future : futures) {
                        try {
                            RuleCheckResult result = future.get();
                            if (!result.isPassed()) {
                                violations.add(result.getViolation());
                            }
                        } catch (Exception e) {
                            log.error("Error checking rule: {}", e.getMessage());
                            // В случае ошибки считаем правило пройденным (fail-open)
                        }
                    }
                }).join();

        // Проверяем специальные условия
        boolean autoApprove = checkAutoApproveConditions(event, details);

        return new RuleResult(violations, autoApprove);
    }

    /**
     * Проверяет конкретное правило
     */
    private RuleCheckResult checkRule(RuleConfig ruleConfig, AppealEvent event, AppealDetails details) {
        RuleCheckResult result = new RuleCheckResult();

        switch (ruleConfig.getRuleType()) {
            case ACTIVE_APPEALS:
                result.setPassed(checkActiveAppealsRule(event));
                if (!result.isPassed()) {
                    result.setViolation(createViolation(
                            "ACTIVE_APPEALS",
                            "Client has active appeals in the same category",
                            event
                    ));
                }
                break;

            case WORKING_HOURS:
                result.setPassed(checkWorkingHoursRule(event));
                if (!result.isPassed()) {
                    result.setViolation(createViolation(
                            "WORKING_HOURS",
                            "Appeal received outside working hours",
                            event
                    ));
                }
                break;

            case PRIORITY_CHECK:
                result.setPassed(checkPriorityRule(details));
                if (!result.isPassed()) {
                    result.setViolation(createViolation(
                            "PRIORITY_CHECK",
                            "Appeal does not meet priority requirements",
                            event
                    ));
                }
                break;

            case CATEGORY_VALIDATION:
                result.setPassed(checkCategoryRule(event, details));
                if (!result.isPassed()) {
                    result.setViolation(createViolation(
                            "CATEGORY_VALIDATION",
                            "Invalid category or subcategory",
                            event
                    ));
                }
                break;

            case CLIENT_RESTRICTIONS:
                result.setPassed(checkClientRestrictions(event, details));
                if (!result.isPassed()) {
                    result.setViolation(createViolation(
                            "CLIENT_RESTRICTIONS",
                            "Client has restrictions",
                            event
                    ));
                }
                break;
        }

        return result;
    }

    /**
     * Проверка правила активных обращений
     */
    private boolean checkActiveAppealsRule(AppealEvent event) {
        try {
            // В реальной реализации используем WindowStore для проверки
            // Здесь упрощенная логика для примера

            // Проверяем наличие активных обращений за последние 24 часа
            // В реальном приложении это было бы:
            // activeAppealsProcessor.hasActiveAppeals(event.getClientId(), event.getCategory())

            // Заглушка: для тестирования считаем, что нет активных обращений
            return true;

        } catch (Exception e) {
            log.error("Error checking active appeals rule: {}", e.getMessage());
            return true; // fail-open стратегия
        }
    }

    /**
     * Проверка правила рабочего времени
     */
    private boolean checkWorkingHoursRule(AppealEvent event) {
        try {
            LocalDateTime eventTime = event.getTimestamp();
            LocalTime time = eventTime.toLocalTime();

            // Базовые рабочие часы: 9:00-18:00 в будни
            boolean isWeekday = eventTime.getDayOfWeek().getValue() <= 5; // Пн-Пт
            boolean isWithinHours = !time.isBefore(LocalTime.of(9, 0)) &&
                    !time.isAfter(LocalTime.of(18, 0));

            // Для определенных категорий могут быть другие правила
            if ("COMPLAINT".equals(event.getCategory())) {
                // Жалобы обрабатываются круглосуточно
                return true;
            }

            if ("BILLING".equals(event.getCategory())) {
                // Биллинг: 8:00-20:00
                isWithinHours = !time.isBefore(LocalTime.of(8, 0)) &&
                        !time.isAfter(LocalTime.of(20, 0));
            }

            return isWeekday && isWithinHours;

        } catch (Exception e) {
            log.error("Error checking working hours rule: {}", e.getMessage());
            return true; // fail-open стратегия
        }
    }

    /**
     * Проверка правила приоритета
     */
    private boolean checkPriorityRule(AppealDetails details) {
        if (details == null) return true;

        // Автоматическое одобрение срочных обращений
        if (Boolean.TRUE.equals(details.getIsUrgent())) {
            return true;
        }

        // Проверяем приоритет
        String priority = details.getPriority();
        if (priority != null) {
            // Высокий и критический приоритет проходят автоматически
            return priority.equalsIgnoreCase("HIGH") ||
                    priority.equalsIgnoreCase("CRITICAL");
        }

        return true;
    }

    /**
     * Проверка валидности категории
     */
    private boolean checkCategoryRule(AppealEvent event, AppealDetails details) {
        if (details == null) return true;

        // Проверяем соответствие категорий
        return event.getCategory().equalsIgnoreCase(details.getCategory());
    }

    /**
     * Проверка ограничений клиента
     */
    private boolean checkClientRestrictions(AppealEvent event, AppealDetails details) {
        if (details == null) return true;

        // Проверяем score удовлетворенности
        Integer score = details.getSatisfactionScore();
        if (score != null && score < 3) {
            // Клиенты с низким score требуют ручной модерации
            return false;
        }

        return true;
    }

    /**
     * Проверяет условия для автоматического одобрения
     */
    private boolean checkAutoApproveConditions(AppealEvent event, AppealDetails details) {
        if (details == null) return false;

        // Условия для автоматического одобрения:
        // 1. Срочное обращение
        if (Boolean.TRUE.equals(details.getIsUrgent())) {
            return true;
        }

        // 2. Высокий приоритет
        if ("CRITICAL".equalsIgnoreCase(details.getPriority())) {
            return true;
        }

        // 3. Высокий satisfaction score
        if (details.getSatisfactionScore() != null &&
                details.getSatisfactionScore() >= 9) {
            return true;
        }

        return false;
    }

    /**
     * Создает объект нарушения правила
     */
    private RuleViolation createViolation(String ruleName, String message, AppealEvent event) {
        RuleViolation violation = new RuleViolation();
        violation.setRuleName(ruleName);
        violation.setMessage(message);
        violation.setAppealId(event.getAppealId());
        violation.setClientId(event.getClientId());
        return violation;
    }

    /**
     * Инициализация конфигурации правил
     */
    private void initializeRuleConfigs() {
        ruleConfigs.add(new RuleConfig(
                "active_appeals_rule",
                RuleType.ACTIVE_APPEALS,
                "Check if client has active appeals in same category",
                true,
                1
        ));

        ruleConfigs.add(new RuleConfig(
                "working_hours_rule",
                RuleType.WORKING_HOURS,
                "Check if appeal is received within working hours",
                true,
                2
        ));

        ruleConfigs.add(new RuleConfig(
                "priority_rule",
                RuleType.PRIORITY_CHECK,
                "Check appeal priority",
                true,
                3
        ));

        ruleConfigs.add(new RuleConfig(
                "category_rule",
                RuleType.CATEGORY_VALIDATION,
                "Validate appeal category",
                true,
                4
        ));

        ruleConfigs.add(new RuleConfig(
                "client_restrictions_rule",
                RuleType.CLIENT_RESTRICTIONS,
                "Check client restrictions",
                false, // Отключено по умолчанию
                5
        ));
    }

    /**
     * Получает статистику по правилам
     */
    public RuleStats getStats() {
        // В реальной реализации собираем статистику из State Stores
        return new RuleStats();
    }

    // Вспомогательные классы

    /**
     * Типы правил
     */
    public enum RuleType {
        ACTIVE_APPEALS,
        WORKING_HOURS,
        PRIORITY_CHECK,
        CATEGORY_VALIDATION,
        CLIENT_RESTRICTIONS
    }

    /**
     * Конфигурация правила
     */
    public static class RuleConfig {
        private final String name;
        private final RuleType ruleType;
        private final String description;
        private boolean enabled;
        private final int priority;

        public RuleConfig(String name, RuleType ruleType, String description,
                          boolean enabled, int priority) {
            this.name = name;
            this.ruleType = ruleType;
            this.description = description;
            this.enabled = enabled;
            this.priority = priority;
        }

        // Геттеры и сеттеры
        public String getName() { return name; }
        public RuleType getRuleType() { return ruleType; }
        public String getDescription() { return description; }
        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public int getPriority() { return priority; }
    }

    /**
     * Результат проверки правила
     */
    public static class RuleCheckResult {
        private boolean passed;
        private RuleViolation violation;

        // Геттеры и сеттеры
        public boolean isPassed() { return passed; }
        public void setPassed(boolean passed) { this.passed = passed; }
        public RuleViolation getViolation() { return violation; }
        public void setViolation(RuleViolation violation) { this.violation = violation; }
    }

    /**
     * Итоговый результат применения всех правил
     */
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

        public List<RuleViolation> getViolations() { return violations; }
        public boolean isAutoApprove() { return autoApprove; }
    }

    /**
     * Статистика работы правил
     */
    public static class RuleStats {
        private long totalChecks = 0;
        private long passedChecks = 0;
        private long failedChecks = 0;
        private long autoApprovals = 0;

        // Геттеры и сеттеры
        public long getTotalChecks() { return totalChecks; }
        public void setTotalChecks(long totalChecks) { this.totalChecks = totalChecks; }
        public long getPassedChecks() { return passedChecks; }
        public void setPassedChecks(long passedChecks) { this.passedChecks = passedChecks; }
        public long getFailedChecks() { return failedChecks; }
        public void setFailedChecks(long failedChecks) { this.failedChecks = failedChecks; }
        public long getAutoApprovals() { return autoApprovals; }
        public void setAutoApprovals(long autoApprovals) { this.autoApprovals = autoApprovals; }

        public double getPassRate() {
            return totalChecks > 0 ? (double) passedChecks / totalChecks * 100 : 0;
        }
    }
}