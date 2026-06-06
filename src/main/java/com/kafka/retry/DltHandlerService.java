package com.kafka.retry;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafka.model.entity.FailedEvent;
import com.kafka.model.entity.FailedEventStatus;
import com.kafka.model.event.OrderEvent;
import com.kafka.repository.FailedEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * DLT Handler — called when a message lands in the Dead Letter Topic.
 *
 * Responsibilities:
 *  - Persist the failed event to the DB for inspection
 *  - Log with enough detail for ops teams to investigate
 *  - (In production) trigger alert via PagerDuty, Slack, or email
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class DltHandlerService {

    private final FailedEventRepository failedEventRepository;
    private final ObjectMapper objectMapper;

    @Transactional
    public void handleFailedOrderEvent(OrderEvent event, String failureReason, String topic) {
        log.error("=== DLT EVENT RECEIVED ===");
        log.error("Topic: {}", topic);
        log.error("EventId: {}", event.getEventId());
        log.error("EventType: {}", event.getEventType());
        log.error("OrderId: {}", event.getOrderId());
        log.error("RetryCount: {}", event.getRetryCount());
        log.error("FailureReason: {}", failureReason);
        log.error("Requires manual intervention!");

        try {
            String payload = objectMapper.writeValueAsString(event);
            FailedEvent failedEvent = FailedEvent.builder()
                .eventId(event.getEventId())
                .eventType(event.getEventType())
                .topic(topic)
                .payload(payload)
                .failureReason(failureReason)
                .retryCount(event.getRetryCount())
                .status(FailedEventStatus.PENDING_REVIEW)
                .build();
            failedEventRepository.save(failedEvent);
        } catch (Exception e) {
            log.error("Failed to persist DLT event: {}", e.getMessage());
        }

        // In production: send to PagerDuty / Slack webhook here
        sendAlert(event, failureReason);
    }

    private void sendAlert(OrderEvent event, String reason) {
        // Placeholder — wire to your alerting system
        log.error("ALERT: Event {} of type {} failed after max retries. Reason: {}",
            event.getEventId(), event.getEventType(), reason);
    }
}