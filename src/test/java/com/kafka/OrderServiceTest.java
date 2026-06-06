package com.kafka;

import com.kafka.dto.OrderRequest;
import com.kafka.dto.OrderResponse;
import com.kafka.model.entity.Order;
import com.kafka.model.entity.OrderStatus;
import com.kafka.model.event.OrderEvent;
import com.kafka.producer.OrderEventProducer;
import com.kafka.repository.OrderRepository;
import com.kafka.service.OrderService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import java.math.BigDecimal;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class OrderServiceTest {

    @Mock private OrderRepository orderRepository;
    @Mock private OrderEventProducer orderEventProducer;
    @InjectMocks private OrderService orderService;

    private OrderRequest request;

    @BeforeEach
    void setUp() {
        request = new OrderRequest();
        request.setCustomerId("CUST-001");
        request.setCustomerEmail("customer@example.com");
        request.setTotalAmount(new BigDecimal("250.00"));
    }

    @Test
    void createOrder_Success_ViaOutbox() {
        Order savedOrder = Order.builder()
            .id(1L).customerId("CUST-001")
            .customerEmail("customer@example.com")
            .totalAmount(new BigDecimal("250.00"))
            .status(OrderStatus.PENDING)
            .build();

        when(orderRepository.save(any(Order.class))).thenReturn(savedOrder);
        doNothing().when(orderEventProducer).publishViaOutbox(any(OrderEvent.class));

        OrderResponse response = orderService.createOrder(request);

        assertThat(response).isNotNull();
        assertThat(response.getId()).isEqualTo(1L);
        assertThat(response.getStatus()).isEqualTo(OrderStatus.PENDING);
        assertThat(response.getTotalAmount()).isEqualByComparingTo("250.00");

        verify(orderRepository).save(any(Order.class));
        verify(orderEventProducer).publishViaOutbox(any(OrderEvent.class));
        verify(orderEventProducer, never()).publishDirect(any());
    }

    @Test
    void createOrder_Direct_Success() {
        Order savedOrder = Order.builder()
            .id(2L).customerId("CUST-002")
            .customerEmail("customer2@example.com")
            .totalAmount(new BigDecimal("100.00"))
            .status(OrderStatus.PENDING)
            .build();

        when(orderRepository.save(any(Order.class))).thenReturn(savedOrder);
        doNothing().when(orderEventProducer).publishDirect(any(OrderEvent.class));

        OrderResponse response = orderService.createOrderDirect(request);

        assertThat(response).isNotNull();
        verify(orderEventProducer).publishDirect(any(OrderEvent.class));
        verify(orderEventProducer, never()).publishViaOutbox(any());
    }
}