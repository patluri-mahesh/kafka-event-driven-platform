package com.kafka.service;

import com.kafka.model.entity.Order;
import com.kafka.model.entity.OrderStatus;
import com.kafka.model.event.PaymentEvent;
import com.kafka.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentProcessingService {

    private final OrderRepository orderRepository;

    @Transactional
    public void process(PaymentEvent event) {
        log.info("Processing payment event: type={}, orderId={}", event.getEventType(), event.getOrderId());

        switch (event.getEventType()) {
            case "PAYMENT_SUCCESS"  -> handlePaymentSuccess(event);
            case "PAYMENT_FAILED"   -> handlePaymentFailed(event);
            case "PAYMENT_REFUNDED" -> handlePaymentRefunded(event);
            default -> log.warn("Unknown payment event type: {}", event.getEventType());
        }
    }

    private void handlePaymentSuccess(PaymentEvent event) {
        orderRepository.findById(event.getOrderId()).ifPresent(order -> {
            order.setStatus(OrderStatus.CONFIRMED);
            orderRepository.save(order);
            log.info("Order {} confirmed after payment success. TxnId: {}",
                event.getOrderId(), event.getTransactionId());
        });
    }

    private void handlePaymentFailed(PaymentEvent event) {
        orderRepository.findById(event.getOrderId()).ifPresent(order -> {
            order.setStatus(OrderStatus.PAYMENT_FAILED);
            orderRepository.save(order);
            log.warn("Order {} marked as PAYMENT_FAILED. Reason: {}",
                event.getOrderId(), event.getFailureReason());
        });
    }

    private void handlePaymentRefunded(PaymentEvent event) {
        orderRepository.findById(event.getOrderId()).ifPresent(order -> {
            order.setStatus(OrderStatus.CANCELLED);
            orderRepository.save(order);
            log.info("Order {} cancelled after refund.", event.getOrderId());
        });
    }
}