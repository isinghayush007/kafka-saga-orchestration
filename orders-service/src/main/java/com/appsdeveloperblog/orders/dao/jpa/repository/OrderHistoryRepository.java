package com.appsdeveloperblog.orders.dao.jpa.repository;

import com.appsdeveloperblog.core.types.OrderStatus;
import com.appsdeveloperblog.orders.dao.jpa.entity.OrderHistoryEntity;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Repository
public interface OrderHistoryRepository extends ReactiveCrudRepository<OrderHistoryEntity, UUID> {
    Flux<OrderHistoryEntity> findByOrderId(UUID orderId);

    Mono<Boolean> existsByOrderIdAndStatus(UUID orderId, OrderStatus status);
}