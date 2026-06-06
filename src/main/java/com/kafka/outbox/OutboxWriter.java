package com.kafka.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafka.model.entity.OutboxEvent;
import com.kafka.model.event.OrderEvent;
import com.kafka.repository.OutboxRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * Writes events to the outbox table — must be called within the same transaction
 * as the business entity write. This ensures atomicity.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxWriter {

    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;

    public void writeOrderEvent(String topic, String key, OrderEvent event) {
        try {
            String payload = objectMapper.writeValueAsString(event);
            OutboxEvent outboxEvent = OutboxEvent.builder()
                .topic(topic)
                .eventKey(key)
                .eventType(event.getEventType())
                .payload(payload)
                .published(false)
                .build();
            outboxRepository.save(outboxEvent);
            log.debug("Written to outbox: topic={}, key={}, type={}", topic, key, event.getEventType());
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize event for outbox: {}", e.getMessage());
            throw new RuntimeException("Failed to write event to outbox", e);
        }
    }
}