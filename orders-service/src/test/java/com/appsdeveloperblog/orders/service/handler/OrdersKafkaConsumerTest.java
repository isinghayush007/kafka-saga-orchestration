package com.appsdeveloperblog.orders.service.handler;

import com.appsdeveloperblog.core.dto.commands.ApproveOrderCommand;
import com.appsdeveloperblog.core.dto.commands.ProcessPaymentCommand;
import com.appsdeveloperblog.core.dto.commands.ReserveProductCommand;
import com.appsdeveloperblog.core.dto.events.CancelProductReservationCommand;
import com.appsdeveloperblog.core.dto.events.OrderApprovedEvent;
import com.appsdeveloperblog.core.dto.events.OrderCreatedEvent;
import com.appsdeveloperblog.core.dto.events.PaymentFailedEvent;
import com.appsdeveloperblog.core.dto.events.PaymentProcessedEvent;
import com.appsdeveloperblog.core.dto.events.ProductReservationCancelledEvent;
import com.appsdeveloperblog.core.dto.events.ProductReservationFailedEvent;
import com.appsdeveloperblog.core.dto.events.ProductReservedEvent;
import com.appsdeveloperblog.core.dto.events.RejectOrderCommand;
import com.appsdeveloperblog.core.types.OrderStatus;
import com.appsdeveloperblog.orders.service.OrderHistoryService;
import com.appsdeveloperblog.orders.service.OrderService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.reactive.ReactiveKafkaConsumerTemplate;
import org.springframework.kafka.core.reactive.ReactiveKafkaProducerTemplate;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.TransactionManager;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrdersKafkaConsumerTest {

    private static final String ORDERS_EVENTS_TOPIC = "orders-events";
    private static final String ORDERS_COMMANDS_TOPIC = "orders-commands";
    private static final String PRODUCTS_COMMANDS_TOPIC = "products-commands";
    private static final String PAYMENTS_COMMANDS_TOPIC = "payments-commands";
    private static final String ORDERS_COMMANDS_DLQ_TOPIC = "orders-commands-dlq";

    @Mock
    private ReactiveKafkaConsumerTemplate<String, Object> consumerTemplate;

    @Mock
    private ReactiveKafkaProducerTemplate<String, Object> producerTemplate;

    @Mock
    private OrderService orderService;

    @Mock
    private OrderHistoryService orderHistoryService;

    private OrdersKafkaConsumer consumer;

    @BeforeEach
    void setUp() {
        consumer = new OrdersKafkaConsumer(
                consumerTemplate,
                producerTemplate,
                orderService,
                orderHistoryService,
                ORDERS_EVENTS_TOPIC,
                ORDERS_COMMANDS_TOPIC,
                PRODUCTS_COMMANDS_TOPIC,
                PAYMENTS_COMMANDS_TOPIC,
                ORDERS_COMMANDS_DLQ_TOPIC
        );
    }

    @Test
    void handleRecord_onOrderCreated_sendsReserveProductCommandAndRecordsCreatedHistory() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(orderId, productId, UUID.randomUUID(), 2);
        when(producerTemplate.send(eq(PRODUCTS_COMMANDS_TOPIC), eq(orderId.toString()), any()))
                .thenReturn(Mono.empty());
        when(orderHistoryService.add(orderId, OrderStatus.CREATED)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.handleRecord(record(event)))
                .verifyComplete();

        ArgumentCaptor<ReserveProductCommand> captor = ArgumentCaptor.forClass(ReserveProductCommand.class);
        verify(producerTemplate).send(eq(PRODUCTS_COMMANDS_TOPIC), eq(orderId.toString()), captor.capture());
        assertThat(captor.getValue().getOrderId()).isEqualTo(orderId);
        assertThat(captor.getValue().getProductId()).isEqualTo(productId);
        assertThat(captor.getValue().getProductQuantity()).isEqualTo(2);
        verify(orderHistoryService).add(orderId, OrderStatus.CREATED);
    }

    @Test
    void handleRecord_onProductReserved_sendsProcessPaymentCommand() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        ProductReservedEvent event = new ProductReservedEvent(orderId, productId, new BigDecimal("29.99"), 2);
        when(producerTemplate.send(eq(PAYMENTS_COMMANDS_TOPIC), eq(orderId.toString()), any()))
                .thenReturn(Mono.empty());

        StepVerifier.create(consumer.handleRecord(record(event)))
                .verifyComplete();

        ArgumentCaptor<ProcessPaymentCommand> captor = ArgumentCaptor.forClass(ProcessPaymentCommand.class);
        verify(producerTemplate).send(eq(PAYMENTS_COMMANDS_TOPIC), eq(orderId.toString()), captor.capture());
        assertThat(captor.getValue().getOrderId()).isEqualTo(orderId);
        assertThat(captor.getValue().getProductId()).isEqualTo(productId);
        assertThat(captor.getValue().getProductPrice()).isEqualTo(new BigDecimal("29.99"));
        assertThat(captor.getValue().getProductQuantity()).isEqualTo(2);
        verifyNoInteractions(orderHistoryService);
    }

    @Test
    void handleRecord_onPaymentProcessed_sendsApproveOrderCommand() {
        UUID orderId = UUID.randomUUID();
        PaymentProcessedEvent event = new PaymentProcessedEvent(orderId, UUID.randomUUID());
        when(producerTemplate.send(eq(ORDERS_COMMANDS_TOPIC), eq(orderId.toString()), any()))
                .thenReturn(Mono.empty());

        StepVerifier.create(consumer.handleRecord(record(event)))
                .verifyComplete();

        ArgumentCaptor<ApproveOrderCommand> captor = ArgumentCaptor.forClass(ApproveOrderCommand.class);
        verify(producerTemplate).send(eq(ORDERS_COMMANDS_TOPIC), eq(orderId.toString()), captor.capture());
        assertThat(captor.getValue().getOrderId()).isEqualTo(orderId);
    }

    @Test
    void handleRecord_onOrderApproved_recordsApprovedHistory() {
        UUID orderId = UUID.randomUUID();
        when(orderHistoryService.add(orderId, OrderStatus.APPROVED)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.handleRecord(record(new OrderApprovedEvent(orderId))))
                .verifyComplete();

        verify(orderHistoryService).add(orderId, OrderStatus.APPROVED);
        verifyNoInteractions(producerTemplate);
    }

    @Test
    void handleRecord_onPaymentFailed_sendsCancelProductReservationCommand() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        PaymentFailedEvent event = new PaymentFailedEvent(orderId, productId, 2);
        when(producerTemplate.send(eq(PRODUCTS_COMMANDS_TOPIC), eq(orderId.toString()), any()))
                .thenReturn(Mono.empty());

        StepVerifier.create(consumer.handleRecord(record(event)))
                .verifyComplete();

        ArgumentCaptor<CancelProductReservationCommand> captor =
                ArgumentCaptor.forClass(CancelProductReservationCommand.class);
        verify(producerTemplate).send(eq(PRODUCTS_COMMANDS_TOPIC), eq(orderId.toString()), captor.capture());
        assertThat(captor.getValue().getOrderId()).isEqualTo(orderId);
        assertThat(captor.getValue().getProductId()).isEqualTo(productId);
        assertThat(captor.getValue().getProductQuantity()).isEqualTo(2);
        verifyNoInteractions(orderHistoryService);
    }

    @Test
    void handleRecord_onProductReservationCancelled_sendsRejectOrderCommandAndRecordsRejectedHistory() {
        UUID orderId = UUID.randomUUID();
        ProductReservationCancelledEvent event = new ProductReservationCancelledEvent(UUID.randomUUID(), orderId);
        when(producerTemplate.send(eq(ORDERS_COMMANDS_TOPIC), eq(orderId.toString()), any()))
                .thenReturn(Mono.empty());
        when(orderHistoryService.add(orderId, OrderStatus.REJECTED)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.handleRecord(record(event)))
                .verifyComplete();

        ArgumentCaptor<RejectOrderCommand> captor = ArgumentCaptor.forClass(RejectOrderCommand.class);
        verify(producerTemplate).send(eq(ORDERS_COMMANDS_TOPIC), eq(orderId.toString()), captor.capture());
        assertThat(captor.getValue().getOrderId()).isEqualTo(orderId);
        verify(orderHistoryService).add(orderId, OrderStatus.REJECTED);
    }

    @Test
    void handleRecord_onProductReservationFailed_sendsRejectOrderCommandAndRecordsRejectedHistory() {
        UUID orderId = UUID.randomUUID();
        ProductReservationFailedEvent event =
                new ProductReservationFailedEvent(orderId, UUID.randomUUID(), 9999);
        when(producerTemplate.send(eq(ORDERS_COMMANDS_TOPIC), eq(orderId.toString()), any()))
                .thenReturn(Mono.empty());
        when(orderHistoryService.add(orderId, OrderStatus.REJECTED)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.handleRecord(record(event)))
                .verifyComplete();

        ArgumentCaptor<RejectOrderCommand> captor = ArgumentCaptor.forClass(RejectOrderCommand.class);
        verify(producerTemplate).send(eq(ORDERS_COMMANDS_TOPIC), eq(orderId.toString()), captor.capture());
        assertThat(captor.getValue().getOrderId()).isEqualTo(orderId);
        verify(orderHistoryService).add(orderId, OrderStatus.REJECTED);
    }

    @Test
    void handleRecord_onApproveOrderCommand_approvesOrderAndPublishesOrderApprovedEvent() {
        UUID orderId = UUID.randomUUID();
        when(orderService.approveOrder(orderId)).thenReturn(Mono.empty());
        when(producerTemplate.send(eq(ORDERS_EVENTS_TOPIC), eq(orderId.toString()), any(OrderApprovedEvent.class)))
                .thenReturn(Mono.empty());

        StepVerifier.create(consumer.handleRecord(record(new ApproveOrderCommand(orderId))))
                .verifyComplete();

        verify(orderService).approveOrder(orderId);
        ArgumentCaptor<OrderApprovedEvent> captor = ArgumentCaptor.forClass(OrderApprovedEvent.class);
        verify(producerTemplate).send(eq(ORDERS_EVENTS_TOPIC), eq(orderId.toString()), captor.capture());
        assertThat(captor.getValue().getOrderId()).isEqualTo(orderId);
        verifyNoInteractions(orderHistoryService);
    }

    @Test
    void handleRecord_onRejectOrderCommand_rejectsOrderWithoutPublishing() {
        UUID orderId = UUID.randomUUID();
        when(orderService.rejectOrder(orderId)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.handleRecord(record(new RejectOrderCommand(orderId))))
                .verifyComplete();

        verify(orderService).rejectOrder(orderId);
        verifyNoInteractions(producerTemplate);
        verifyNoInteractions(orderHistoryService);
    }

    @Test
    void handleRecord_sendsUnsupportedPayloadToDlqWithOriginalCoordinatesAndHeaders() {
        ConsumerRecord<String, Object> record =
                new ConsumerRecord<>("orders-commands", 2, 42L, "key", "bad-payload");
        byte[] headerValue = "deserialization-error".getBytes(StandardCharsets.UTF_8);
        record.headers().add("spring.deserializer.exception.value", headerValue);
        when(producerTemplate.send(eq(ORDERS_COMMANDS_DLQ_TOPIC), eq("key"), any()))
                .thenReturn(Mono.empty());

        StepVerifier.create(consumer.handleRecord(record))
                .verifyComplete();

        ArgumentCaptor<Object> payloadCaptor = ArgumentCaptor.forClass(Object.class);
        verify(producerTemplate).send(eq(ORDERS_COMMANDS_DLQ_TOPIC), eq("key"), payloadCaptor.capture());
        assertThat(payloadCaptor.getValue()).isInstanceOf(Map.class);
        Map<?, ?> payload = (Map<?, ?>) payloadCaptor.getValue();
        assertThat(payload.get("topic")).isEqualTo("orders-commands");
        assertThat(payload.get("partition")).isEqualTo(2);
        assertThat(payload.get("offset")).isEqualTo(42L);
        assertThat(payload.get("key")).isEqualTo("key");
        assertThat(payload.get("value")).isEqualTo("bad-payload");
        Map<?, ?> headers = (Map<?, ?>) payload.get("headers");
        assertThat(headers.get("spring.deserializer.exception.value"))
                .isEqualTo(Base64.getEncoder().encodeToString(headerValue));
    }

    @Test
    void handleRecord_sendsPermanentDataFailureToDlq() {
        OrderCreatedEvent event = new OrderCreatedEvent(null, UUID.randomUUID(), UUID.randomUUID(), 2);
        when(producerTemplate.send(eq(ORDERS_COMMANDS_DLQ_TOPIC), eq("key"), any()))
                .thenReturn(Mono.empty());

        StepVerifier.create(consumer.handleRecord(record(event)))
                .verifyComplete();

        verify(producerTemplate).send(eq(ORDERS_COMMANDS_DLQ_TOPIC), eq("key"), any());
        verifyNoInteractions(orderHistoryService);
    }

    @Test
    void handleRecord_doesNotSendTransientFailureToDlq() {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(orderId, UUID.randomUUID(), UUID.randomUUID(), 2);
        when(producerTemplate.send(eq(PRODUCTS_COMMANDS_TOPIC), eq(orderId.toString()), any()))
                .thenReturn(Mono.error(new RuntimeException("broker unavailable")));
        when(orderHistoryService.add(orderId, OrderStatus.CREATED)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.handleRecord(record(event)))
                .expectError(RuntimeException.class)
                .verify();

        verify(producerTemplate, never()).send(eq(ORDERS_COMMANDS_DLQ_TOPIC), any(), any());
    }

    @Test
    void handleRecord_sendsMalformedNullPayloadToDlqWithUnknownKey() {
        ConsumerRecord<String, Object> record = new ConsumerRecord<>("orders-commands", 0, 7L, null, null);
        when(producerTemplate.send(eq(ORDERS_COMMANDS_DLQ_TOPIC), eq("unknown"), any()))
                .thenReturn(Mono.empty());

        StepVerifier.create(consumer.handleRecord(record))
                .verifyComplete();

        ArgumentCaptor<Object> payloadCaptor = ArgumentCaptor.forClass(Object.class);
        verify(producerTemplate).send(eq(ORDERS_COMMANDS_DLQ_TOPIC), eq("unknown"), payloadCaptor.capture());
        Map<?, ?> payload = (Map<?, ?>) payloadCaptor.getValue();
        assertThat(payload.get("topic")).isEqualTo("orders-commands");
        assertThat(payload.get("offset")).isEqualTo(7L);
        assertThat(payload.get("key")).isNull();
        assertThat(payload.get("value")).isNull();
    }

    @Test
    void handleRecord_propagatesKafkaSendFailures() {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(orderId, UUID.randomUUID(), UUID.randomUUID(), 2);
        when(producerTemplate.send(eq(PRODUCTS_COMMANDS_TOPIC), eq(orderId.toString()), any()))
                .thenReturn(Mono.error(new RuntimeException("send failed")));
        when(orderHistoryService.add(orderId, OrderStatus.CREATED)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.handleRecord(record(event)))
                .expectError(RuntimeException.class)
                .verify();
    }

    @Test
    void consume_commitsBatchWithoutAbort_whenHandlersSucceed() {
        UUID orderId = UUID.randomUUID();
        TransactionManager transactionManager = mock(TransactionManager.class);
        when(producerTemplate.transactionManager()).thenReturn(transactionManager);
        when(transactionManager.commit()).thenReturn(Mono.empty());
        when(consumerTemplate.receiveExactlyOnce(transactionManager))
                .thenReturn(Flux.just(Flux.just(record(new OrderApprovedEvent(orderId)))));
        when(orderHistoryService.add(orderId, OrderStatus.APPROVED)).thenReturn(Mono.empty());

        StepVerifier.create(consumer.consume())
                .verifyComplete();

        verify(transactionManager).commit();
        verify(transactionManager, never()).abort();
    }

    @Test
    void consume_abortsAndRetries_whenHandlerFailsWithTransientError() {
        UUID orderId = UUID.randomUUID();
        TransactionManager transactionManager = mock(TransactionManager.class);
        AtomicBoolean commitSubscribed = new AtomicBoolean();
        when(producerTemplate.transactionManager()).thenReturn(transactionManager);
        when(transactionManager.commit())
                .thenReturn(Mono.empty().doOnSubscribe(ignored -> commitSubscribed.set(true)));
        when(transactionManager.abort()).thenReturn(Mono.empty());
        when(consumerTemplate.receiveExactlyOnce(transactionManager))
                .thenReturn(Flux.just(Flux.just(record(new OrderApprovedEvent(orderId)))));
        when(orderHistoryService.add(orderId, OrderStatus.APPROVED))
                .thenReturn(Mono.error(new RuntimeException("db unavailable")));

        Disposable subscription = consumer.consume().subscribe();
        try {
            await().atMost(Duration.ofSeconds(2))
                    .untilAsserted(() -> verify(transactionManager, atLeastOnce()).abort());
        } finally {
            subscription.dispose();
        }

        assertThat(commitSubscribed).isFalse();
    }

    private ConsumerRecord<String, Object> record(Object payload) {
        return new ConsumerRecord<>("orders-events", 0, 0L, "key", payload);
    }
}