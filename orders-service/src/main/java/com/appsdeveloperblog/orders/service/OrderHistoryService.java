package com.appsdeveloperblog.orders.service;

import com.appsdeveloperblog.core.types.OrderStatus;
import com.appsdeveloperblog.orders.dto.OrderHistory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.UUID;

public interface OrderHistoryService {
    Mono<Void> add(UUID orderId, OrderStatus orderStatus);

    Flux<OrderHistory> findByOrderId(UUID orderId);
}