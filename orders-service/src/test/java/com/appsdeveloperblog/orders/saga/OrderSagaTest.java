package com.appsdeveloperblog.orders.saga;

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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderSagaTest {

    private static final String PRODUCTS_COMMANDS_TOPIC = "products-commands";
    private static final String PAYMENTS_COMMANDS_TOPIC = "payments-commands";
    private static final String ORDERS_COMMANDS_TOPIC = "orders-commands";

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Mock
    private OrderHistoryService orderHistoryService;

    private OrderSaga orderSaga;

    @BeforeEach
    void setUp() {
        orderSaga = new OrderSaga(
                kafkaTemplate,
                PRODUCTS_COMMANDS_TOPIC,
                PAYMENTS_COMMANDS_TOPIC,
                ORDERS_COMMANDS_TOPIC,
                orderHistoryService
        );
    }

    @Test
    void onOrderCreated_sendsReserveProductCommandAndRecordsCreatedHistory() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(orderId, productId, UUID.randomUUID(), 2);
        when(orderHistoryService.add(any(), any())).thenReturn(Mono.empty());

        orderSaga.handleEvent(event);

        ArgumentCaptor<ReserveProductCommand> captor = ArgumentCaptor.forClass(ReserveProductCommand.class);
        verify(kafkaTemplate).send(eq(PRODUCTS_COMMANDS_TOPIC), eq(orderId.toString()), captor.capture());
        assertThat(captor.getValue().getOrderId()).isEqualTo(orderId);
        assertThat(captor.getValue().getProductId()).isEqualTo(productId);
        assertThat(captor.getValue().getProductQuantity()).isEqualTo(2);
        verify(orderHistoryService).add(orderId, OrderStatus.CREATED);
    }

    @Test
    void onProductReserved_sendsProcessPaymentCommand() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        ProductReservedEvent event = new ProductReservedEvent(orderId, productId, new BigDecimal("29.99"), 2);

        orderSaga.handleEvent(event);

        ArgumentCaptor<ProcessPaymentCommand> captor = ArgumentCaptor.forClass(ProcessPaymentCommand.class);
        verify(kafkaTemplate).send(eq(PAYMENTS_COMMANDS_TOPIC), eq(orderId.toString()), captor.capture());
        assertThat(captor.getValue().getOrderId()).isEqualTo(orderId);
        assertThat(captor.getValue().getProductId()).isEqualTo(productId);
        assertThat(captor.getValue().getProductPrice()).isEqualTo(new BigDecimal("29.99"));
        assertThat(captor.getValue().getProductQuantity()).isEqualTo(2);
        verifyNoInteractions(orderHistoryService);
    }

    @Test
    void onPaymentProcessed_sendsApproveOrderCommand() {
        UUID orderId = UUID.randomUUID();
        PaymentProcessedEvent event = new PaymentProcessedEvent(orderId, UUID.randomUUID());

        orderSaga.handleEvent(event);

        ArgumentCaptor<ApproveOrderCommand> captor = ArgumentCaptor.forClass(ApproveOrderCommand.class);
        verify(kafkaTemplate).send(eq(ORDERS_COMMANDS_TOPIC), eq(orderId.toString()), captor.capture());
        assertThat(captor.getValue().getOrderId()).isEqualTo(orderId);
    }

    @Test
    void onOrderApproved_recordsApprovedHistory() {
        UUID orderId = UUID.randomUUID();

        when(orderHistoryService.add(any(), any())).thenReturn(Mono.empty());

        orderSaga.handleEvent(new OrderApprovedEvent(orderId));

        verify(orderHistoryService).add(orderId, OrderStatus.APPROVED);
        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    void onPaymentFailed_sendsCancelProductReservationCommand() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        PaymentFailedEvent event = new PaymentFailedEvent(orderId, productId, 2);

        orderSaga.handleEvent(event);

        ArgumentCaptor<CancelProductReservationCommand> captor = ArgumentCaptor.forClass(CancelProductReservationCommand.class);
        verify(kafkaTemplate).send(eq(PRODUCTS_COMMANDS_TOPIC), eq(orderId.toString()), captor.capture());
        assertThat(captor.getValue().getOrderId()).isEqualTo(orderId);
        assertThat(captor.getValue().getProductId()).isEqualTo(productId);
        assertThat(captor.getValue().getProductQuantity()).isEqualTo(2);
        verifyNoInteractions(orderHistoryService);
    }

    @Test
    void onProductReservationCancelled_sendsRejectOrderCommandAndRecordsRejectedHistory() {
        UUID orderId = UUID.randomUUID();
        ProductReservationCancelledEvent event = new ProductReservationCancelledEvent(UUID.randomUUID(), orderId);
        when(orderHistoryService.add(any(), any())).thenReturn(Mono.empty());

        orderSaga.handleEvent(event);

        ArgumentCaptor<RejectOrderCommand> captor = ArgumentCaptor.forClass(RejectOrderCommand.class);
        verify(kafkaTemplate).send(eq(ORDERS_COMMANDS_TOPIC), eq(orderId.toString()), captor.capture());
        assertThat(captor.getValue().getOrderId()).isEqualTo(orderId);
        verify(orderHistoryService).add(orderId, OrderStatus.REJECTED);
    }

    @Test
    void onProductReservationFailed_sendsRejectOrderCommandAndRecordsRejectedHistory() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        ProductReservationFailedEvent event = new ProductReservationFailedEvent(orderId, productId, 9999);
        when(orderHistoryService.add(any(), any())).thenReturn(Mono.empty());

        orderSaga.handleEvent(event);

        ArgumentCaptor<RejectOrderCommand> captor = ArgumentCaptor.forClass(RejectOrderCommand.class);
        verify(kafkaTemplate).send(eq(ORDERS_COMMANDS_TOPIC), eq(orderId.toString()), captor.capture());
        assertThat(captor.getValue().getOrderId()).isEqualTo(orderId);
        verify(orderHistoryService).add(orderId, OrderStatus.REJECTED);
    }
}