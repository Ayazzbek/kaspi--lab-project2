package org.example.service_1.topology.processors;

import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.example.service_1.dto.AppealEvent;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

@Component
public class IdempotencyProcessor implements Processor<String, AppealEvent, String, AppealEvent> {

    private ProcessorContext<String, AppealEvent> context;
    private KeyValueStore<String, String> processedEventsStore;

    private static final String STORE_NAME = "processed-events-store";
    private static final DateTimeFormatter TIMESTAMP_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    @Override
    public void init(ProcessorContext<String, AppealEvent> context) {
        this.context = context;
        this.processedEventsStore = context.getStateStore(STORE_NAME);
    }

    @Override
    public void process(Record<String, AppealEvent> record) {
        AppealEvent event = record.value();
        String eventId = event.getEventId();

        // Проверяем, был ли уже обработан этот eventId
        String processedTimestamp = processedEventsStore.get(eventId);

        if (processedTimestamp != null) {
            // Событие уже обработано - пропускаем его
            System.out.printf("Duplicate event skipped: %s, previously processed at: %s%n",
                    eventId, processedTimestamp);

            // Можно также записать метрику или логировать статистику
            incrementDuplicateCounter();

            // Не передаем событие дальше - останавливаем обработку
            return;
        }

        // Событие новое - помечаем как обработанное
        markAsProcessed(eventId, record.timestamp());

        // Передаем событие дальше по цепочке обработки
        context.forward(record);
    }

    @Override
    public void close() {
        // Очистка ресурсов
    }

    /**
     * Помечает событие как обработанное
     */
    private void markAsProcessed(String eventId, long timestamp) {
        String processingTimestamp = LocalDateTime.now().format(TIMESTAMP_FORMATTER);
        String storeValue = String.format("%s|%d", processingTimestamp, timestamp);

        processedEventsStore.put(eventId, storeValue);

        // Можно добавить TTL для автоматической очистки старых записей
        // В Kafka Streams 3.0+ можно использовать TTL store
    }

    /**
     * Проверяет, было ли событие обработано
     */
    public boolean isProcessed(String eventId) {
        return processedEventsStore.get(eventId) != null;
    }

    /**
     * Получает время обработки события
     */
    public String getProcessingTime(String eventId) {
        String value = processedEventsStore.get(eventId);
        if (value != null) {
            String[] parts = value.split("\\|");
            return parts.length > 0 ? parts[0] : null;
        }
        return null;
    }

    /**
     * Удаляет запись о событии (для тестирования или сброса состояния)
     */
    public void removeProcessedEvent(String eventId) {
        processedEventsStore.delete(eventId);
    }

    /**
     * Получает статистику по обработанным событиям
     */
    public ProcessedEventsStats getStats() {
        long totalProcessed = 0;
        long uniqueEvents = 0;

        // В реальной реализации нужно использовать approximateNumEntries()
        // или итерацию по всем ключам для небольших stores

        return new ProcessedEventsStats(totalProcessed, uniqueEvents);
    }

    /**
     * Увеличивает счетчик дубликатов
     */
    private void incrementDuplicateCounter() {
        // В реальной реализации можно использовать метрики или отдельный store
        // для отслеживания статистики дубликатов
    }

    /**
     * Класс для хранения статистики обработанных событий
     */
    public static class ProcessedEventsStats {
        private final long totalProcessed;
        private final long uniqueEvents;

        public ProcessedEventsStats(long totalProcessed, long uniqueEvents) {
            this.totalProcessed = totalProcessed;
            this.uniqueEvents = uniqueEvents;
        }

        public long getTotalProcessed() { return totalProcessed; }
        public long getUniqueEvents() { return uniqueEvents; }
        public long getDuplicates() { return totalProcessed - uniqueEvents; }
    }
}