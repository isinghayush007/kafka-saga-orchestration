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
import reactor.kafka.sender.SenderRecord;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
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
        when(reactiveKafkaProducerTemplate.sendTransactionally(any(SenderRecord.class)))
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

        @SuppressWarnings({"rawtypes", "unchecked"})
        ArgumentCaptor<SenderRecord> recordCaptor = ArgumentCaptor.forClass(SenderRecord.class);
        verify(reactiveKafkaProducerTemplate).sendTransactionally(recordCaptor.capture());
        SenderRecord record = recordCaptor.getValue();
        assertThat(record.topic()).isEqualTo(ORDERS_EVENTS_TOPIC);
        assertThat(record.key()).isEqualTo(saved.getId().toString());
        assertThat(record.value()).isInstanceOf(OrderCreatedEvent.class);
        OrderCreatedEvent event = (OrderCreatedEvent) record.value();
        assertThat(event.getOrderId()).isEqualTo(saved.getId());
        assertThat(event.getCustomerId()).isEqualTo(customerId);
        assertThat(event.getProductId()).isEqualTo(productId);
        assertThat(event.getProductQuantity()).isEqualTo(3);
    }

    @Test
    void placeOrder_publishesEventEvenIfSubscriberCancelsAfterSaveStarts() {
        UUID customerId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        Order requested = new Order(customerId, productId, 3, null);
        when(orderRepository.save(any(OrderEntity.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0))
                        .delayElement(Duration.ofMillis(100)));
        when(reactiveKafkaProducerTemplate.sendTransactionally(any(SenderRecord.class)))
                .thenReturn(Mono.empty());

        StepVerifier.create(orderService.placeOrder(requested))
                .thenCancel()
                .verify();

        await().atMost(Duration.ofSeconds(1)).untilAsserted(() ->
                verify(reactiveKafkaProducerTemplate).sendTransactionally(any(SenderRecord.class)));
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