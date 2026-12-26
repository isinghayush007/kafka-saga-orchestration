package com.appsdeveloperblog.orders.service;

import com.appsdeveloperblog.core.types.OrderStatus;
import com.appsdeveloperblog.orders.dao.jpa.entity.OrderHistoryEntity;
import com.appsdeveloperblog.orders.dao.jpa.repository.OrderHistoryRepository;
import com.appsdeveloperblog.orders.dto.OrderHistory;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.UUID;

@Service
public class OrderHistoryServiceImpl implements OrderHistoryService {
    private final OrderHistoryRepository orderHistoryRepository;

    public OrderHistoryServiceImpl(OrderHistoryRepository orderHistoryRepository) {
        this.orderHistoryRepository = orderHistoryRepository;
    }

    @Override
    public Mono<Void> add(UUID orderId, OrderStatus orderStatus) {
        return orderHistoryRepository.existsByOrderIdAndStatus(orderId, orderStatus)
                .flatMap(exists -> {
                    if (exists) {
                        return Mono.empty();
                    }
                    OrderHistoryEntity entity = new OrderHistoryEntity();
                    entity.setId(UUID.randomUUID());
                    entity.setOrderId(orderId);
                    entity.setStatus(orderStatus);
                    entity.setCreatedAt(LocalDateTime.now());
                    return orderHistoryRepository.save(entity).then();
                });
    }

    @Override
    public Flux<OrderHistory> findByOrderId(UUID orderId) {
        return orderHistoryRepository.findByOrderId(orderId)
                .map(this::toOrderHistory);
    }

    private OrderHistory toOrderHistory(OrderHistoryEntity entity) {
        OrderHistory orderHistory = new OrderHistory();
        orderHistory.setId(entity.getId());
        orderHistory.setOrderId(entity.getOrderId());
        orderHistory.setStatus(entity.getStatus());
        orderHistory.setCreatedAt(entity.getCreatedAt() == null ? null : Timestamp.valueOf(entity.getCreatedAt()));
        return orderHistory;
    }
}