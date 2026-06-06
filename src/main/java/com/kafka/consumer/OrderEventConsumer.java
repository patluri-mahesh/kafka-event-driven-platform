package com.kafka.consumer;

import com.kafka.config.KafkaTopicConfig;
import com.kafka.model.event.OrderEvent;
import com.kafka.retry.DltHandlerService;
import com.kafka.retry.IdempotencyService;
import com.kafka.service.OrderProcessingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

/**
 * Order Event Consumer — demonstrates:
 *
 * 1. @RetryableTopic: Spring Kafka auto-routes failed messages through
 *    retry topics with exponential backoff, then to DLT after max attempts.
 *
 * 2. Idempotency check: before processing, verify eventId not already processed.
 *    This handles duplicates that arise from Kafka's at-least-once delivery.
 *
 * 3. @DltHandler: catches messages that exhausted all retries.
 *
 * Retry flow:
 *   order.order-events (immediate)
 *   → order.order-events.retry-1 (after 1 minute)
 *   → order.order-events.retry-2 (after 5 minutes)
 *   → order.order-events.DLT (permanently failed — manual review)
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventConsumer {

    private static final String CONSUMER_GROUP = "order-consumer-group";

    private final IdempotencyService idempotencyService;
    private final OrderProcessingService orderProcessingService;
    private final DltHandlerService dltHandlerService;

    @RetryableTopic(
        attempts = "3",
        backoff = @Backoff(delay = 60_000, multiplier = 5.0, maxDelay = 300_000),
        topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
        dltTopicSuffix = ".DLT",
        autoCreateTopics = "false"  // we create topics explicitly in KafkaTopicConfig
    )
    @KafkaListener(
        topics = KafkaTopicConfig.ORDER_EVENTS,
        groupId = CONSUMER_GROUP,
        containerFactory = "orderKafkaListenerFactory"
    )
    public void consume(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = record.value();
        log.info("Received order event — eventId: {}, type: {}, partition: {}, offset: {}",
            event.getEventId(), event.getEventType(),
            record.partition(), record.offset());

        // Step 1: Idempotency check
        if (idempotencyService.isAlreadyProcessed(event.getEventId(), CONSUMER_GROUP)) {
            log.warn("Skipping duplicate event: {}", event.getEventId());
            return;
        }

        // Step 2: Process the event
        try {
            orderProcessingService.process(event);
        } catch (Exception e) {
            log.error("Processing failed for eventId: {}. Error: {}. Will retry.",
                event.getEventId(), e.getMessage());
            event.setRetryCount(event.getRetryCount() + 1);
            throw e;  // re-throw triggers retry routing
        }

        // Step 3: Mark as processed (idempotency)
        idempotencyService.markAsProcessed(event.getEventId(), event.getEventType(), CONSUMER_GROUP);
        log.info("Successfully processed event: {}", event.getEventId());
    }

    @DltHandler
    public void handleDlt(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = record.value();
        log.error("Event reached DLT after all retries exhausted — eventId: {}, orderId: {}",
            event.getEventId(), event.getOrderId());
        dltHandlerService.handleFailedOrderEvent(
            event,
            "Exhausted all retry attempts",
            record.topic()
        );
    }
}