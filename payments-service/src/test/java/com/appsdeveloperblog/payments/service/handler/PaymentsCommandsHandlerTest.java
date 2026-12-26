package com.appsdeveloperblog.payments.service.handler;

import com.appsdeveloperblog.core.dto.Payment;
import com.appsdeveloperblog.core.dto.commands.ProcessPaymentCommand;
import com.appsdeveloperblog.core.dto.events.PaymentFailedEvent;
import com.appsdeveloperblog.core.dto.events.PaymentProcessedEvent;
import com.appsdeveloperblog.core.exceptions.CreditCardProcessorUnavailableException;
import com.appsdeveloperblog.payments.service.PaymentService;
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
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentsCommandsHandlerTest {

    private static final String PAYMENTS_EVENTS_TOPIC = "payments-events";

    @Mock
    private PaymentService paymentService;

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    private PaymentsCommandsHandler handler;

    @BeforeEach
    void setUp() {
        handler = new PaymentsCommandsHandler(paymentService, kafkaTemplate, PAYMENTS_EVENTS_TOPIC);
    }

    @Test
    void handleProcessPaymentCommand_publishesPaymentProcessedEvent_whenPaymentSucceeds() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        UUID paymentId = UUID.randomUUID();
        ProcessPaymentCommand command = new ProcessPaymentCommand(orderId, productId, new BigDecimal("29.99"), 2);
        Payment processedPayment = new Payment(paymentId, orderId, productId, new BigDecimal("29.99"), 2);
        when(paymentService.process(any(Payment.class))).thenReturn(Mono.just(processedPayment));

        handler.handleCommand(command);

        ArgumentCaptor<PaymentProcessedEvent> eventCaptor = ArgumentCaptor.forClass(PaymentProcessedEvent.class);
        verify(kafkaTemplate).send(eq(PAYMENTS_EVENTS_TOPIC), eq(orderId.toString()), eventCaptor.capture());
        assertThat(eventCaptor.getValue().getOrderId()).isEqualTo(orderId);
        assertThat(eventCaptor.getValue().getPaymentId()).isEqualTo(paymentId);
    }

    @Test
    void handleProcessPaymentCommand_publishesPaymentFailedEvent_whenCardProcessorIsUnavailable() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        ProcessPaymentCommand command = new ProcessPaymentCommand(orderId, productId, new BigDecimal("29.99"), 2);
        when(paymentService.process(any(Payment.class)))
                .thenReturn(Mono.error(new CreditCardProcessorUnavailableException(new RuntimeException("down"))));

        handler.handleCommand(command);

        ArgumentCaptor<PaymentFailedEvent> eventCaptor = ArgumentCaptor.forClass(PaymentFailedEvent.class);
        verify(kafkaTemplate).send(eq(PAYMENTS_EVENTS_TOPIC), eq(orderId.toString()), eventCaptor.capture());
        assertThat(eventCaptor.getValue().getOrderId()).isEqualTo(orderId);
        assertThat(eventCaptor.getValue().getproductId()).isEqualTo(productId);
        assertThat(eventCaptor.getValue().getProductQuantity()).isEqualTo(2);
    }
}