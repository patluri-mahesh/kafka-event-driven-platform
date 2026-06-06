package com.kafka.service;

import com.kafka.model.entity.Order;
import com.kafka.model.entity.OrderStatus;
import com.kafka.model.event.OrderEvent;
import com.kafka.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderProcessingService {

    private final OrderRepository orderRepository;

    @Transactional
    public void process(OrderEvent event) {
        log.info("Processing order event: type={}, orderId={}", event.getEventType(), event.getOrderId());

        switch (event.getEventType()) {
            case "ORDER_CREATED"    -> handleOrderCreated(event);
            case "ORDER_CONFIRMED"  -> handleOrderConfirmed(event);
            case "ORDER_CANCELLED"  -> handleOrderCancelled(event);
            default -> log.warn("Unknown order event type: {}", event.getEventType());
        }
    }

    private void handleOrderCreated(OrderEvent event) {
        // Simulate processing — e.g. inventory check, fraud check
        log.info("Processing ORDER_CREATED for orderId: {}", event.getOrderId());
        // Simulate occasional transient failure for retry demo
        if (Math.random() < 0.1) {
            throw new RuntimeException("Transient error — simulated for retry demo");
        }
        log.info("Order created event processed successfully: {}", event.getOrderId());
    }

    private void handleOrderConfirmed(OrderEvent event) {
        log.info("Processing ORDER_CONFIRMED for orderId: {}", event.getOrderId());
        orderRepository.findById(event.getOrderId()).ifPresent(order -> {
            order.setStatus(OrderStatus.CONFIRMED);
            orderRepository.save(order);
        });
    }

    private void handleOrderCancelled(OrderEvent event) {
        log.info("Processing ORDER_CANCELLED for orderId: {}", event.getOrderId());
        orderRepository.findById(event.getOrderId()).ifPresent(order -> {
            order.setStatus(OrderStatus.CANCELLED);
            orderRepository.save(order);
        });
    }
}