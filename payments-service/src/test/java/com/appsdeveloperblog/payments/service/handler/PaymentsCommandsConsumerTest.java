package com.appsdeveloperblog.payments.service.handler;

import com.appsdeveloperblog.core.dto.Payment;
import com.appsdeveloperblog.core.dto.commands.ProcessPaymentCommand;
import com.appsdeveloperblog.core.dto.events.PaymentFailedEvent;
import com.appsdeveloperblog.core.dto.events.PaymentProcessedEvent;
import com.appsdeveloperblog.core.exceptions.CreditCardProcessorUnavailableException;
import com.appsdeveloperblog.payments.service.PaymentService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.reactive.ReactiveKafkaConsumerTemplate;
import org.springframework.kafka.core.reactive.ReactiveKafkaProducerTemplate;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentsCommandsConsumerTest {

    private static final String PAYMENTS_EVENTS_TOPIC = "payments-events";

    @Mock
    private ReactiveKafkaConsumerTemplate<String, Object> consumerTemplate;

    @Mock
    private ReactiveKafkaProducerTemplate<String, Object> producerTemplate;

    @Mock
    private PaymentService paymentService;

    private PaymentsCommandsConsumer consumer;

    @BeforeEach
    void setUp() {
        consumer = new PaymentsCommandsConsumer(
                consumerTemplate,
                producerTemplate,
                paymentService,
                PAYMENTS_EVENTS_TOPIC
        );
    }

    @Test
    void handleRecord_publishesPaymentProcessedEvent_whenPaymentSucceeds() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        UUID paymentId = UUID.randomUUID();
        Payment processedPayment = new Payment(paymentId, orderId, productId, new BigDecimal("29.99"), 2);
        when(paymentService.process(any(Payment.class))).thenReturn(Mono.just(processedPayment));
        when(producerTemplate.send(eq(PAYMENTS_EVENTS_TOPIC), eq(orderId.toString()), any(PaymentProcessedEvent.class)))
                .thenReturn(Mono.empty());
        var command = new ProcessPaymentCommand(orderId, productId, new BigDecimal("29.99"), 2);
        var record = new ConsumerRecord<String, Object>("payments-commands", 0, 0L, orderId.toString(), command);

        StepVerifier.create(consumer.handleRecord(record))
                .verifyComplete();

        ArgumentCaptor<PaymentProcessedEvent> eventCaptor = ArgumentCaptor.forClass(PaymentProcessedEvent.class);
        verify(producerTemplate).send(eq(PAYMENTS_EVENTS_TOPIC), eq(orderId.toString()), eventCaptor.capture());
        assertThat(eventCaptor.getValue().getOrderId()).isEqualTo(orderId);
        assertThat(eventCaptor.getValue().getPaymentId()).isEqualTo(paymentId);
    }

    @Test
    void handleRecord_ignoresUnsupportedPayload() {
        var record = new ConsumerRecord<String, Object>("payments-commands", 0, 0L, "key", null);

        StepVerifier.create(consumer.handleRecord(record))
                .verifyComplete();

        verifyNoInteractions(producerTemplate);
    }

    @Test
    void handleRecord_publishesPaymentFailedEvent_whenCardProcessorIsUnavailable() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        when(paymentService.process(any(Payment.class)))
                .thenReturn(Mono.error(new CreditCardProcessorUnavailableException(new RuntimeException("down"))));
        when(producerTemplate.send(eq(PAYMENTS_EVENTS_TOPIC), eq(orderId.toString()), any(PaymentFailedEvent.class)))
                .thenReturn(Mono.empty());
        var command = new ProcessPaymentCommand(orderId, productId, new BigDecimal("29.99"), 2);
        var record = new ConsumerRecord<String, Object>("payments-commands", 0, 0L, orderId.toString(), command);

        StepVerifier.create(consumer.handleRecord(record))
                .verifyComplete();

        ArgumentCaptor<PaymentFailedEvent> eventCaptor = ArgumentCaptor.forClass(PaymentFailedEvent.class);
        verify(producerTemplate).send(eq(PAYMENTS_EVENTS_TOPIC), eq(orderId.toString()), eventCaptor.capture());
        assertThat(eventCaptor.getValue().getOrderId()).isEqualTo(orderId);
        assertThat(eventCaptor.getValue().getproductId()).isEqualTo(productId);
        assertThat(eventCaptor.getValue().getProductQuantity()).isEqualTo(2);
    }
}