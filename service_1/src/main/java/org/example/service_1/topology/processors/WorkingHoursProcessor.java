package org.example.service_1.topology.processors;

import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.example.service_1.dto.AppealEvent;
import org.example.service_1.dto.RuleViolation;
import org.springframework.stereotype.Component;

import java.time.DayOfWeek;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.HashMap;
import java.util.Map;

@Component
public class WorkingHoursProcessor implements Processor<String, AppealEvent, String, RuleViolation> {

    private ProcessorContext<String, RuleViolation> context;
    private KeyValueStore<String, String> ruleViolationsStore;

    private static final String VIOLATIONS_STORE_NAME = "rule-violations-store";

    // Конфигурация рабочих часов по категориям
    private final Map<String, WorkingHoursConfig> workingHoursConfig = new HashMap<>();

    // Конфигурация по умолчанию
    private static final WorkingHoursConfig DEFAULT_CONFIG =
            new WorkingHoursConfig(LocalTime.of(9, 0), LocalTime.of(18, 0),
                    DayOfWeek.MONDAY, DayOfWeek.FRIDAY);

    public WorkingHoursProcessor() {
        // Инициализация конфигурации рабочих часов
        initializeWorkingHoursConfig();
    }

    @Override
    public void init(ProcessorContext<String, RuleViolation> context) {
        this.context = context;
        this.ruleViolationsStore = context.getStateStore(VIOLATIONS_STORE_NAME);
    }

    @Override
    public void process(Record<String, AppealEvent> record) {
        AppealEvent event = record.value();
        LocalDateTime eventTime = event.getTimestamp();

        WorkingHoursConfig config = workingHoursConfig.getOrDefault(
                event.getCategory(),
                DEFAULT_CONFIG
        );

        boolean isWorkingDay =
                eventTime.getDayOfWeek() != DayOfWeek.SATURDAY &&
                        eventTime.getDayOfWeek() != DayOfWeek.SUNDAY;

        boolean isWithinHours =
                !eventTime.toLocalTime().isBefore(config.getStartTime()) &&
                        !eventTime.toLocalTime().isAfter(config.getEndTime());

        if (!isWorkingDay || !isWithinHours) {

            RuleViolation violation = new RuleViolation();
            violation.setRuleName("WORKING_HOURS");
            violation.setAppealId(event.getAppealId());
            violation.setClientId(event.getClientId());
            violation.setMessage(
                    "Appeal received outside working hours. Time=" +
                            eventTime.toLocalTime()
            );

            ruleViolationsStore.put(
                    "violation:" + event.getEventId() + ":WORKING_HOURS",
                    violation.getMessage()
            );

            context.forward(
                    new Record<>(record.key(), violation, record.timestamp())
            );
        }

    }


    @Override
    public void close() {
    }

    private void initializeWorkingHoursConfig() {
        workingHoursConfig.put("TECH_SUPPORT",
                new WorkingHoursConfig(LocalTime.of(9, 0), LocalTime.of(18, 0),
                        DayOfWeek.MONDAY, DayOfWeek.FRIDAY));

        // BILLING: 8:00-20:00, Пн-Пт
        workingHoursConfig.put("BILLING",
                new WorkingHoursConfig(LocalTime.of(8, 0), LocalTime.of(20, 0),
                        DayOfWeek.MONDAY, DayOfWeek.FRIDAY));

        // COMPLAINT: круглосуточно
        workingHoursConfig.put("COMPLAINT",
                new WorkingHoursConfig(LocalTime.of(0, 0), LocalTime.of(23, 59),
                        null, null));

        // FEEDBACK: 10:00-16:00, Пн-Пт
        workingHoursConfig.put("FEEDBACK",
                new WorkingHoursConfig(LocalTime.of(10, 0), LocalTime.of(16, 0),
                        DayOfWeek.MONDAY, DayOfWeek.FRIDAY));
    }

    private static class WorkingHoursConfig {
        private final LocalTime startTime;
        private final LocalTime endTime;
        private final DayOfWeek startDay;
        private final DayOfWeek endDay;

        public WorkingHoursConfig(LocalTime startTime, LocalTime endTime,
                                  DayOfWeek startDay, DayOfWeek endDay) {
            this.startTime = startTime;
            this.endTime = endTime;
            this.startDay = startDay;
            this.endDay = endDay;
        }

        public LocalTime getStartTime() { return startTime; }
        public LocalTime getEndTime() { return endTime; }
        public DayOfWeek getStartDay() { return startDay; }
        public DayOfWeek getEndDay() { return endDay; }
    }
}