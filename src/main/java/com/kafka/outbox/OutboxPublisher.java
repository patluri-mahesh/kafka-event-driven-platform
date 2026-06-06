package com.kafka.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafka.model.entity.OutboxEvent;
import com.kafka.model.event.OrderEvent;
import com.kafka.repository.OutboxRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import java.time.LocalDateTime;
import java.util.List;

/**
 * Outbox Pattern Publisher
 *
 * Problem it solves:
 *   Without outbox: If DB write succeeds but Kafka publish fails,
 *   the event is permanently lost. Classic dual-write problem.
 *
 * Solution:
 *   1. In the same DB transaction as the business write, also write to outbox table.
 *   2. This scheduler picks up unpublished events every 5 seconds.
 *   3. Publishes to Kafka and marks as published.
 *   4. If Kafka is down, events stay in outbox until Kafka recovers — no loss.
 *
 * Trade-off: At-least-once delivery. Consumer must handle duplicates (idempotency).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxPublisher {

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, OrderEvent> orderKafkaTemplate;
    private final ObjectMapper objectMapper;

    private static final int MAX_RETRIES = 5;

    @Scheduled(fixedDelay = 5000)   // runs every 5 seconds
    @Transactional
    public void publishPendingEvents() {
        List<OutboxEvent> pending = outboxRepository.findUnpublishedWithRetries(MAX_RETRIES);

        if (pending.isEmpty()) return;

        log.debug("Found {} unpublished outbox events", pending.size());

        for (OutboxEvent outboxEvent : pending) {
            try {
                OrderEvent event = objectMapper.readValue(outboxEvent.getPayload(), OrderEvent.class);

                orderKafkaTemplate.send(outboxEvent.getTopic(), outboxEvent.getEventKey(), event)
                    .whenComplete((result, ex) -> {
                        if (ex == null) {
                            outboxEvent.setPublished(true);
                            outboxEvent.setPublishedAt(LocalDateTime.now());
                            outboxRepository.save(outboxEvent);
                            log.info("Outbox event published: id={}, topic={}, key={}",
                                outboxEvent.getId(), outboxEvent.getTopic(), outboxEvent.getEventKey());
                        } else {
                            outboxEvent.setRetryCount(outboxEvent.getRetryCount() + 1);
                            outboxRepository.save(outboxEvent);
                            log.error("Failed to publish outbox event id={}, retry={}: {}",
                                outboxEvent.getId(), outboxEvent.getRetryCount(), ex.getMessage());
                        }
                    });

            } catch (Exception e) {
                outboxEvent.setRetryCount(outboxEvent.getRetryCount() + 1);
                outboxRepository.save(outboxEvent);
                log.error("Error deserializing outbox event id={}: {}", outboxEvent.getId(), e.getMessage());
            }
        }
    }
}