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
public class PaymentEvent {
    private String eventId;
    private String eventType;      // PAYMENT_SUCCESS, PAYMENT_FAILED, PAYMENT_REFUNDED
    private Long orderId;
    private Long paymentId;
    private BigDecimal amount;
    private String transactionId;
    private String failureReason;
    private LocalDateTime occurredAt;
}