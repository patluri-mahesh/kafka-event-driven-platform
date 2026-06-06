package com.kafka.retry;

import com.kafka.model.entity.ProcessedEvent;
import com.kafka.repository.ProcessedEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Idempotency Service — prevents duplicate event processing.
 *
 * How it works:
 *   1. Before processing a Kafka message, call isAlreadyProcessed(eventId, consumerGroup)
 *   2. If true → skip (duplicate detected)
 *   3. If false → process the event, then call markAsProcessed(...)
 *
 * Backed by a DB table (processed_events) so it survives restarts.
 * Each consumer group tracks processed events independently.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class IdempotencyService {

    private final ProcessedEventRepository processedEventRepository;

    public boolean isAlreadyProcessed(String eventId, String consumerGroup) {
        boolean exists = processedEventRepository.existsByEventIdAndConsumerGroup(eventId, consumerGroup);
        if (exists) {
            log.warn("Duplicate event detected — eventId: {}, consumerGroup: {}", eventId, consumerGroup);
        }
        return exists;
    }

    @Transactional
    public void markAsProcessed(String eventId, String eventType, String consumerGroup) {
        ProcessedEvent record = ProcessedEvent.builder()
            .eventId(eventId)
            .eventType(eventType)
            .consumerGroup(consumerGroup)
            .build();
        processedEventRepository.save(record);
        log.debug("Marked event as processed — eventId: {}, group: {}", eventId, consumerGroup);
    }
}