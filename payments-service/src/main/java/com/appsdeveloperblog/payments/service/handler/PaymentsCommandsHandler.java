package com.appsdeveloperblog.payments.service.handler;

import com.appsdeveloperblog.core.dto.Payment;
import com.appsdeveloperblog.core.dto.commands.ProcessPaymentCommand;
import com.appsdeveloperblog.core.dto.events.PaymentFailedEvent;
import com.appsdeveloperblog.core.dto.events.PaymentProcessedEvent;
import com.appsdeveloperblog.core.exceptions.CreditCardProcessorUnavailableException;
import com.appsdeveloperblog.payments.service.PaymentService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;


@Component
@KafkaListener(topics = "${payments.commands.topic.name}")
public class PaymentsCommandsHandler {

    private final PaymentService paymentService;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String paymentsEventsTopicName;

    private final Logger LOGGER = LoggerFactory.getLogger(this.getClass());

    public PaymentsCommandsHandler(
            PaymentService paymentService,
            KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${payments.events.topic.name}") String paymentsEventsTopicName) {
        this.paymentService = paymentService;
        this.kafkaTemplate = kafkaTemplate;
        this.paymentsEventsTopicName = paymentsEventsTopicName;
    }

    @KafkaHandler
    public void handleCommand(@Payload ProcessPaymentCommand command) {
        Payment payment = new Payment(
                command.getOrderId(),
                command.getProductId(),
                command.getProductPrice(),
                command.getProductQuantity()
        );

        // ponytail: Kafka listener is still imperative; replace it with a reactive consumer to remove this block.
        // The Kafka transactional producer is thread-bound, so publish from this listener thread.
        try {
            Payment processedPayment = paymentService.process(payment).block();
            publishProcessedPayment(processedPayment);
        } catch (CreditCardProcessorUnavailableException e) {
            publishFailedPayment(command, e);
        }
    }

    private void publishProcessedPayment(Payment processedPayment) {
        PaymentProcessedEvent event = new PaymentProcessedEvent(
                processedPayment.getOrderId(),
                processedPayment.getId()
        );
        kafkaTemplate.send(paymentsEventsTopicName, processedPayment.getOrderId().toString(), event);
    }

    private void publishFailedPayment(ProcessPaymentCommand command, CreditCardProcessorUnavailableException e) {
        LOGGER.error(e.getLocalizedMessage(), e);
        PaymentFailedEvent event = new PaymentFailedEvent(
                command.getOrderId(),
                command.getProductId(),
                command.getProductQuantity()
        );
        kafkaTemplate.send(paymentsEventsTopicName, command.getOrderId().toString(), event);
    }
}
