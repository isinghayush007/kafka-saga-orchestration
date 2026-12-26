package com.appsdeveloperblog.orders.service;

import com.appsdeveloperblog.core.dto.Order;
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
import org.springframework.kafka.core.reactive.ReactiveKafkaProducerTemplate;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderServiceImplTest {

    private static final String ORDERS_EVENTS_TOPIC = "orders-events";

    @Mock
    private OrderRepository orderRepository;

    @Mock
    private ReactiveKafkaProducerTemplate<String, Object> reactiveKafkaProducerTemplate;

    private OrderServiceImpl orderService;

    @BeforeEach
    void setUp() {
        orderService = new OrderServiceImpl(orderRepository, reactiveKafkaProducerTemplate, ORDERS_EVENTS_TOPIC);
    }

    @Test
    void placeOrder_savesEntityAsCreatedAndPublishesOrderCreatedEvent() {
        UUID customerId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        Order requested = new Order(customerId, productId, 3, null);
        when(orderRepository.save(any(OrderEntity.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        when(reactiveKafkaProducerTemplate.send(
                eq(ORDERS_EVENTS_TOPIC), any(), any(OrderCreatedEvent.class)))
                .thenReturn(Mono.empty());

        StepVerifier.create(orderService.placeOrder(requested))
                .assertNext(placed -> {
                    assertThat(placed.getStatus()).isEqualTo(OrderStatus.CREATED);
                    assertThat(placed.getCustomerId()).isEqualTo(customerId);
                    assertThat(placed.getProductId()).isEqualTo(productId);
                    assertThat(placed.getProductQuantity()).isEqualTo(3);
                    assertThat(placed.getOrderId()).isNotNull();
                })
                .verifyComplete();

        ArgumentCaptor<OrderEntity> entityCaptor = ArgumentCaptor.forClass(OrderEntity.class);
        verify(orderRepository).save(entityCaptor.capture());
        OrderEntity saved = entityCaptor.getValue();
        assertThat(saved.getId()).isNotNull();

        ArgumentCaptor<OrderCreatedEvent> eventCaptor = ArgumentCaptor.forClass(OrderCreatedEvent.class);
        verify(reactiveKafkaProducerTemplate).send(
                eq(ORDERS_EVENTS_TOPIC), eq(saved.getId().toString()), eventCaptor.capture());
        assertThat(eventCaptor.getValue().getOrderId()).isEqualTo(saved.getId());
        assertThat(eventCaptor.getValue().getCustomerId()).isEqualTo(customerId);
        assertThat(eventCaptor.getValue().getProductId()).isEqualTo(productId);
        assertThat(eventCaptor.getValue().getProductQuantity()).isEqualTo(3);
    }

    @Test
    void placeOrder_publishesEventEvenIfSubscriberCancelsAfterSaveStarts() {
        UUID customerId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        Order requested = new Order(customerId, productId, 3, null);
        when(orderRepository.save(any(OrderEntity.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0))
                        .delayElement(Duration.ofMillis(100)));
        when(reactiveKafkaProducerTemplate.send(
                eq(ORDERS_EVENTS_TOPIC), any(), any(OrderCreatedEvent.class)))
                .thenReturn(Mono.empty());

        StepVerifier.create(orderService.placeOrder(requested))
                .thenCancel()
                .verify();

        await().atMost(Duration.ofSeconds(1)).untilAsserted(() ->
                verify(reactiveKafkaProducerTemplate).send(
                        eq(ORDERS_EVENTS_TOPIC), any(), any(OrderCreatedEvent.class)));
    }

    @Test
    void placeOrder_propagatesErrorWhenEventPublishFails() {
        Order requested = new Order(UUID.randomUUID(), UUID.randomUUID(), 3, null);
        when(orderRepository.save(any(OrderEntity.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        when(reactiveKafkaProducerTemplate.send(
                eq(ORDERS_EVENTS_TOPIC), any(), any(OrderCreatedEvent.class)))
                .thenReturn(Mono.error(new RuntimeException("publish failed")));

        StepVerifier.create(orderService.placeOrder(requested))
                .expectError(RuntimeException.class)
                .verify();
    }

    @Test
    void approveOrder_setsStatusApprovedWithoutPublishingEvent() {
        UUID orderId = UUID.randomUUID();
        OrderEntity entity = new OrderEntity();
        entity.setId(orderId);
        entity.setStatus(OrderStatus.CREATED);
        when(orderRepository.findById(orderId)).thenReturn(Mono.just(entity));
        when(orderRepository.save(entity)).thenReturn(Mono.just(entity));

        StepVerifier.create(orderService.approveOrder(orderId))
                .verifyComplete();

        assertThat(entity.getStatus()).isEqualTo(OrderStatus.APPROVED);
        verify(orderRepository).save(entity);
        verifyNoInteractions(reactiveKafkaProducerTemplate);
    }

    @Test
    void approveOrder_throwsIllegalArgumentException_whenOrderDoesNotExist() {
        UUID orderId = UUID.randomUUID();
        when(orderRepository.findById(orderId)).thenReturn(Mono.empty());

        StepVerifier.create(orderService.approveOrder(orderId))
                .expectError(IllegalArgumentException.class)
                .verify();

        verify(orderRepository, never()).save(any());
    }

    @Test
    void rejectOrder_setsStatusRejected() {
        UUID orderId = UUID.randomUUID();
        OrderEntity entity = new OrderEntity();
        entity.setId(orderId);
        entity.setStatus(OrderStatus.CREATED);
        when(orderRepository.findById(orderId)).thenReturn(Mono.just(entity));
        when(orderRepository.save(entity)).thenReturn(Mono.just(entity));

        StepVerifier.create(orderService.rejectOrder(orderId))
                .verifyComplete();

        assertThat(entity.getStatus()).isEqualTo(OrderStatus.REJECTED);
        verify(orderRepository).save(entity);
    }

    @Test
    void rejectOrder_throwsIllegalArgumentException_whenOrderDoesNotExist() {
        UUID orderId = UUID.randomUUID();
        when(orderRepository.findById(orderId)).thenReturn(Mono.empty());

        StepVerifier.create(orderService.rejectOrder(orderId))
                .expectError(IllegalArgumentException.class)
                .verify();

        verify(orderRepository, never()).save(any());
    }
}