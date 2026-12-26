package com.appsdeveloperblog.orders.service;

import com.appsdeveloperblog.core.dto.Order;
import reactor.core.publisher.Mono;

import java.util.UUID;

public interface OrderService {
    Mono<Order> placeOrder(Order order);
    Mono<Void> approveOrder(UUID orderId);
    Mono<Void> rejectOrder(UUID orderId);
}