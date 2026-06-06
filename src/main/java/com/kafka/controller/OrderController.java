package com.kafka.controller;

import com.kafka.dto.ApiResponse;
import com.kafka.dto.OrderRequest;
import com.kafka.dto.OrderResponse;
import com.kafka.model.entity.FailedEvent;
import com.kafka.repository.FailedEventRepository;
import com.kafka.service.OrderService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import java.util.List;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;
    private final FailedEventRepository failedEventRepository;

    @PostMapping
    public ResponseEntity<ApiResponse<OrderResponse>> createOrder(
            @Valid @RequestBody OrderRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED)
            .body(ApiResponse.success(orderService.createOrder(request)));
    }

    @PostMapping("/direct")
    public ResponseEntity<ApiResponse<OrderResponse>> createOrderDirect(
            @Valid @RequestBody OrderRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED)
            .body(ApiResponse.success(orderService.createOrderDirect(request)));
    }

    @GetMapping("/{id}")
    public ResponseEntity<ApiResponse<OrderResponse>> getOrder(@PathVariable Long id) {
        return ResponseEntity.ok(ApiResponse.success(orderService.getOrder(id)));
    }

    @GetMapping
    public ResponseEntity<ApiResponse<List<OrderResponse>>> getAllOrders() {
        return ResponseEntity.ok(ApiResponse.success(orderService.getAllOrders()));
    }

    @GetMapping("/customer/{customerId}")
    public ResponseEntity<ApiResponse<List<OrderResponse>>> getByCustomer(
            @PathVariable String customerId) {
        return ResponseEntity.ok(ApiResponse.success(orderService.getOrdersByCustomer(customerId)));
    }

    // DLT monitoring endpoint — inspect failed events
    @GetMapping("/failed-events")
    public ResponseEntity<ApiResponse<List<FailedEvent>>> getFailedEvents() {
        return ResponseEntity.ok(ApiResponse.success(failedEventRepository.findAll()));
    }
}