package com.kafka.consumer;

import com.kafka.config.KafkaTopicConfig;
import com.kafka.model.event.PaymentEvent;
import com.kafka.retry.IdempotencyService;
import com.kafka.service.PaymentProcessingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentEventConsumer {

    private static final String CONSUMER_GROUP = "payment-consumer-group";

    private final IdempotencyService idempotencyService;
    private final PaymentProcessingService paymentProcessingService;

    @RetryableTopic(
        attempts = "2",
        backoff = @Backoff(delay = 30_000, multiplier = 2.0),
        topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
        dltTopicSuffix = ".DLT"
    )
    @KafkaListener(
        topics = KafkaTopicConfig.PAYMENT_EVENTS,
        groupId = CONSUMER_GROUP,
        containerFactory = "paymentKafkaListenerFactory"
    )
    public void consume(ConsumerRecord<String, PaymentEvent> record) {
        PaymentEvent event = record.value();
        log.info("Received payment event — eventId: {}, type: {}", event.getEventId(), event.getEventType());

        if (idempotencyService.isAlreadyProcessed(event.getEventId(), CONSUMER_GROUP)) {
            log.warn("Skipping duplicate payment event: {}", event.getEventId());
            return;
        }

        paymentProcessingService.process(event);
        idempotencyService.markAsProcessed(event.getEventId(), event.getEventType(), CONSUMER_GROUP);
        log.info("Payment event processed: {}", event.getEventId());
    }

    @DltHandler
    public void handleDlt(ConsumerRecord<String, PaymentEvent> record) {
        PaymentEvent event = record.value();
        log.error("Payment event in DLT — eventId: {}, orderId: {}", event.getEventId(), event.getOrderId());
        // Alert ops team
    }
}