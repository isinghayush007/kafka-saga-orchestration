package com.appsdeveloperblog.orders.service;

import com.appsdeveloperblog.core.dto.Order;
import com.appsdeveloperblog.core.dto.events.OrderApprovedEvent;
import com.appsdeveloperblog.core.dto.events.OrderCreatedEvent;
import com.appsdeveloperblog.core.types.OrderStatus;
import com.appsdeveloperblog.orders.dao.jpa.entity.OrderEntity;
import com.appsdeveloperblog.orders.dao.jpa.repository.OrderRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderServiceImplTest {

    private static final String ORDERS_EVENTS_TOPIC = "orders-events";

    @Mock
    private OrderRepository orderRepository;

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    private OrderServiceImpl orderService;

    @BeforeEach
    void setUp() {
        orderService = new OrderServiceImpl(orderRepository, kafkaTemplate, ORDERS_EVENTS_TOPIC);
    }

    @Test
    void placeOrder_savesEntityAsCreatedAndPublishesOrderCreatedEvent() {
        UUID customerId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        Order requested = new Order(customerId, productId, 3, null);
        when(orderRepository.save(any(OrderEntity.class))).thenAnswer(invocation -> {
            OrderEntity entity = invocation.getArgument(0);
            entity.setId(UUID.randomUUID());
            return entity;
        });

        Order placed = orderService.placeOrder(requested);

        assertThat(placed.getStatus()).isEqualTo(OrderStatus.CREATED);
        assertThat(placed.getCustomerId()).isEqualTo(customerId);
        assertThat(placed.getProductId()).isEqualTo(productId);
        assertThat(placed.getProductQuantity()).isEqualTo(3);
        assertThat(placed.getOrderId()).isNotNull();

        ArgumentCaptor<OrderCreatedEvent> eventCaptor = ArgumentCaptor.forClass(OrderCreatedEvent.class);
        verify(kafkaTemplate).send(eq(ORDERS_EVENTS_TOPIC), eq(placed.getOrderId().toString()), eventCaptor.capture());
        assertThat(eventCaptor.getValue().getOrderId()).isEqualTo(placed.getOrderId());
        assertThat(eventCaptor.getValue().getCustomerId()).isEqualTo(customerId);
        assertThat(eventCaptor.getValue().getProductId()).isEqualTo(productId);
        assertThat(eventCaptor.getValue().getProductQuantity()).isEqualTo(3);
    }

    @Test
    void approveOrder_setsStatusApprovedAndPublishesOrderApprovedEvent() {
        UUID orderId = UUID.randomUUID();
        OrderEntity entity = new OrderEntity();
        entity.setId(orderId);
        entity.setStatus(OrderStatus.CREATED);
        when(orderRepository.findById(orderId)).thenReturn(Optional.of(entity));

        orderService.approveOrder(orderId);

        assertThat(entity.getStatus()).isEqualTo(OrderStatus.APPROVED);
        verify(orderRepository).save(entity);
        ArgumentCaptor<OrderApprovedEvent> eventCaptor = ArgumentCaptor.forClass(OrderApprovedEvent.class);
        verify(kafkaTemplate).send(eq(ORDERS_EVENTS_TOPIC), eq(orderId.toString()), eventCaptor.capture());
        assertThat(eventCaptor.getValue().getOrderId()).isEqualTo(orderId);
    }

    @Test
    void approveOrder_throwsIllegalArgumentException_whenOrderDoesNotExist() {
        UUID orderId = UUID.randomUUID();
        when(orderRepository.findById(orderId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> orderService.approveOrder(orderId))
                .isInstanceOf(IllegalArgumentException.class);

        verify(orderRepository, never()).save(any());
    }

    @Test
    void rejectOrder_setsStatusRejected_andDoesNotPublishAnyEvent() {
        UUID orderId = UUID.randomUUID();
        OrderEntity entity = new OrderEntity();
        entity.setId(orderId);
        entity.setStatus(OrderStatus.CREATED);
        when(orderRepository.findById(orderId)).thenReturn(Optional.of(entity));

        orderService.rejectOrder(orderId);

        assertThat(entity.getStatus()).isEqualTo(OrderStatus.REJECTED);
        verify(orderRepository).save(entity);
    }

    @Test
    void rejectOrder_throwsIllegalArgumentException_whenOrderDoesNotExist() {
        UUID orderId = UUID.randomUUID();
        when(orderRepository.findById(orderId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> orderService.rejectOrder(orderId))
                .isInstanceOf(IllegalArgumentException.class);

        verify(orderRepository, never()).save(any());
    }
}