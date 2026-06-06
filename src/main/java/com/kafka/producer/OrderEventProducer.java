package com.kafka.producer;

import com.kafka.config.KafkaTopicConfig;
import com.kafka.model.event.OrderEvent;
import com.kafka.outbox.OutboxWriter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import java.util.concurrent.CompletableFuture;

/**
 * Order Event Producer — two publishing strategies:
 *
 * 1. Direct publish (publishDirect): sends straight to Kafka.
 *    Fast but risks event loss if Kafka is temporarily unavailable.
 *
 * 2. Outbox publish (publishViaOutbox): writes to outbox table first (in same DB tx).
 *    Scheduler picks it up and publishes to Kafka. Guaranteed delivery.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventProducer {

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
    private final OutboxWriter outboxWriter;

    /**
     * Direct publish — use when you can afford at-most-once semantics
     * or when speed is more critical than guaranteed delivery.
     */
    public void publishDirect(OrderEvent event) {
        log.info("Publishing order event directly: eventId={}, type={}", event.getEventId(), event.getEventType());

        CompletableFuture<SendResult<String, OrderEvent>> future =
            kafkaTemplate.send(KafkaTopicConfig.ORDER_EVENTS, event.getOrderId().toString(), event);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Event published successfully: eventId={}, partition={}, offset={}",
                    event.getEventId(),
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
            } else {
                log.error("Failed to publish event: eventId={}, error={}", event.getEventId(), ex.getMessage());
            }
        });
    }

    /**
     * Outbox publish — guaranteed delivery.
     * Must be called within a @Transactional method so the outbox write
     * and the business entity write commit atomically.
     */
    public void publishViaOutbox(OrderEvent event) {
        log.info("Writing order event to outbox: eventId={}, type={}", event.getEventId(), event.getEventType());
        outboxWriter.writeOrderEvent(
            KafkaTopicConfig.ORDER_EVENTS,
            event.getOrderId().toString(),
            event
        );
    }
}