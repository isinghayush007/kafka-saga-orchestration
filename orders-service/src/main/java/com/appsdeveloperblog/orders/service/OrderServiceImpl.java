package com.appsdeveloperblog.orders.service;

import com.appsdeveloperblog.core.dto.Order;
import com.appsdeveloperblog.core.dto.events.OrderCreatedEvent;
import com.appsdeveloperblog.core.types.OrderStatus;
import com.appsdeveloperblog.orders.dao.jpa.entity.OrderEntity;
import com.appsdeveloperblog.orders.dao.jpa.repository.OrderRepository;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.reactive.ReactiveKafkaProducerTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Service
public class OrderServiceImpl implements OrderService {
    private final OrderRepository orderRepository;
    private final ReactiveKafkaProducerTemplate<String, Object> reactiveKafkaProducerTemplate;
    private final String ordersEventsTopicName;

    public OrderServiceImpl(
            OrderRepository orderRepository,
            @Qualifier("ordersHttpProducerTemplate")
            ReactiveKafkaProducerTemplate<String, Object> reactiveKafkaProducerTemplate,
            @Value("${orders.events.topic.name}") String ordersEventsTopicName
    ) {
        this.orderRepository = orderRepository;
        this.reactiveKafkaProducerTemplate = reactiveKafkaProducerTemplate;
        this.ordersEventsTopicName = ordersEventsTopicName;
    }

    @Override
    public Mono<Order> placeOrder(Order order) {
        OrderEntity entity = new OrderEntity();
        entity.setId(UUID.randomUUID());
        entity.setCustomerId(order.getCustomerId());
        entity.setProductId(order.getProductId());
        entity.setProductQuantity(order.getProductQuantity());
        entity.setStatus(OrderStatus.CREATED);

        return Mono.create(sink -> orderRepository.save(entity)
                .flatMap(saved -> publishOrderCreated(saved).thenReturn(toOrder(saved)))
                .subscribe(sink::success, sink::error));
    }

    @Override
    public Mono<Void> approveOrder(UUID orderId) {
        return updateStatus(orderId, OrderStatus.APPROVED).then();
    }

    @Override
    public Mono<Void> rejectOrder(UUID orderId) {
        return updateStatus(orderId, OrderStatus.REJECTED).then();
    }

    private Mono<OrderEntity> updateStatus(UUID orderId, OrderStatus status) {
        return orderRepository.findById(orderId)
                .switchIfEmpty(Mono.error(new IllegalArgumentException("No order is found with id " + orderId)))
                .flatMap(orderEntity -> {
                    orderEntity.setStatus(status);
                    return orderRepository.save(orderEntity);
                });
    }

    private Mono<Void> publishOrderCreated(OrderEntity entity) {
        OrderCreatedEvent event = new OrderCreatedEvent(
                entity.getId(),
                entity.getProductId(),
                entity.getCustomerId(),
                entity.getProductQuantity()
        );
        return reactiveKafkaProducerTemplate
                .send(ordersEventsTopicName, entity.getId().toString(), event)
                .then();
    }

    private Order toOrder(OrderEntity entity) {
        return new Order(
                entity.getId(),
                entity.getCustomerId(),
                entity.getProductId(),
                entity.getProductQuantity(),
                entity.getStatus()
        );
    }
}