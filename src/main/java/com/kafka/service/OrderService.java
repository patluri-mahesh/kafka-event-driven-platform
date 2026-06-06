package com.kafka.service;

import com.kafka.config.KafkaTopicConfig;
import com.kafka.dto.OrderRequest;
import com.kafka.dto.OrderResponse;
import com.kafka.model.entity.Order;
import com.kafka.model.entity.OrderStatus;
import com.kafka.model.event.OrderEvent;
import com.kafka.producer.OrderEventProducer;
import com.kafka.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OrderEventProducer orderEventProducer;

    /**
     * Creates an order and publishes event via Outbox (guaranteed delivery).
     * Both the Order entity and the OutboxEvent are saved in the same transaction.
     */
    @Transactional
    public OrderResponse createOrder(OrderRequest request) {
        log.info("Creating order for customer: {}", request.getCustomerId());

        Order order = Order.builder()
            .customerId(request.getCustomerId())
            .customerEmail(request.getCustomerEmail())
            .totalAmount(request.getTotalAmount())
            .status(OrderStatus.PENDING)
            .build();

        order = orderRepository.save(order);

        // Build the event
        OrderEvent event = OrderEvent.builder()
            .eventId(UUID.randomUUID().toString())
            .eventType("ORDER_CREATED")
            .orderId(order.getId())
            .customerId(order.getCustomerId())
            .customerEmail(order.getCustomerEmail())
            .totalAmount(order.getTotalAmount())
            .status(order.getStatus().name())
            .occurredAt(LocalDateTime.now())
            .retryCount(0)
            .build();

        // Write to outbox in same transaction — guaranteed not to lose the event
        orderEventProducer.publishViaOutbox(event);

        log.info("Order created: id={} and outbox event written", order.getId());
        return OrderResponse.from(order);
    }

    public OrderResponse getOrder(Long id) {
        return orderRepository.findById(id)
            .map(OrderResponse::from)
            .orElseThrow(() -> new RuntimeException("Order not found: " + id));
    }

    public List<OrderResponse> getOrdersByCustomer(String customerId) {
        return orderRepository.findByCustomerId(customerId).stream()
            .map(OrderResponse::from).collect(Collectors.toList());
    }

    public List<OrderResponse> getAllOrders() {
        return orderRepository.findAll().stream()
            .map(OrderResponse::from).collect(Collectors.toList());
    }

    /**
     * Demonstrates direct publish (without outbox) — for comparison.
     */
    @Transactional
    public OrderResponse createOrderDirect(OrderRequest request) {
        Order order = Order.builder()
            .customerId(request.getCustomerId())
            .customerEmail(request.getCustomerEmail())
            .totalAmount(request.getTotalAmount())
            .status(OrderStatus.PENDING)
            .build();
        order = orderRepository.save(order);

        OrderEvent event = OrderEvent.builder()
            .eventId(UUID.randomUUID().toString())
            .eventType("ORDER_CREATED")
            .orderId(order.getId())
            .customerId(order.getCustomerId())
            .customerEmail(order.getCustomerEmail())
            .totalAmount(order.getTotalAmount())
            .status(order.getStatus().name())
            .occurredAt(LocalDateTime.now())
            .retryCount(0)
            .build();

        orderEventProducer.publishDirect(event);
        return OrderResponse.from(order);
    }
}