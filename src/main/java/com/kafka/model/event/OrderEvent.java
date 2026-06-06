package com.kafka.model.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {
    private String eventId;        // UUID — used for idempotency
    private String eventType;      // ORDER_CREATED, ORDER_CONFIRMED, ORDER_CANCELLED
    private Long orderId;
    private String customerId;
    private String customerEmail;
    private BigDecimal totalAmount;
    private String status;
    private LocalDateTime occurredAt;
    private int retryCount;        // tracks how many times retried
}