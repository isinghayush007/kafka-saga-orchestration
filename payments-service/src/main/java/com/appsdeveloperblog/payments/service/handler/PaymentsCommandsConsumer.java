package com.appsdeveloperblog.payments.service.handler;

import com.appsdeveloperblog.core.dto.Payment;
import com.appsdeveloperblog.core.dto.commands.ProcessPaymentCommand;
import com.appsdeveloperblog.core.dto.events.PaymentFailedEvent;
import com.appsdeveloperblog.core.dto.events.PaymentProcessedEvent;
import com.appsdeveloperblog.core.exceptions.CreditCardProcessorUnavailableException;
import com.appsdeveloperblog.payments.service.PaymentService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.core.reactive.ReactiveKafkaConsumerTemplate;
import org.springframework.kafka.core.reactive.ReactiveKafkaProducerTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
public class PaymentsCommandsConsumer implements SmartLifecycle {

    private static final Logger LOGGER = LoggerFactory.getLogger(PaymentsCommandsConsumer.class);

    private final ReactiveKafkaConsumerTemplate<String, Object> consumerTemplate;
    private final ReactiveKafkaProducerTemplate<String, Object> producerTemplate;
    private final PaymentService paymentService;
    private final String paymentsEventsTopicName;
    private final String paymentsCommandsDlqTopicName;

    private final AtomicBoolean running = new AtomicBoolean();
    private Disposable subscription;

    public PaymentsCommandsConsumer(
            ReactiveKafkaConsumerTemplate<String, Object> consumerTemplate,
            ReactiveKafkaProducerTemplate<String, Object> producerTemplate,
            PaymentService paymentService,
            @Value("${payments.events.topic.name}") String paymentsEventsTopicName,
            @Value("${payments.commands.dlq.topic.name}") String paymentsCommandsDlqTopicName
    ) {
        this.consumerTemplate = consumerTemplate;
        this.producerTemplate = producerTemplate;
        this.paymentService = paymentService;
        this.paymentsEventsTopicName = paymentsEventsTopicName;
        this.paymentsCommandsDlqTopicName = paymentsCommandsDlqTopicName;
    }

    Flux<Void> consume() {
        return consumerTemplate.receiveExactlyOnce(producerTemplate.transactionManager())
                .concatMap(batch -> batch
                        .concatMap(this::handleRecord)
                        .then(producerTemplate.transactionManager().<Void>commit()))
                .onErrorResume(error -> {
                    LOGGER.error("Payment command batch failed", error);
                    return producerTemplate.transactionManager().<Void>abort()
                            .then(Mono.<Void>error(error));
                })
                .retryWhen(Retry.fixedDelay(Long.MAX_VALUE, Duration.ofSeconds(1))
                        .doBeforeRetry(signal -> LOGGER.warn(
                                "Retrying payment command consumer",
                                signal.failure()
                        )))
                .doOnSubscribe(ignored -> running.set(true))
                .doFinally(ignored -> running.set(false));
    }

    Mono<Void> handleRecord(ConsumerRecord<String, Object> record) {
        if (!(record.value() instanceof ProcessPaymentCommand command)) {
            LOGGER.warn("Sending unsupported payment command payload to DLQ: {}", record.value());
            return publishToDlq(record);
        }

        Payment payment = new Payment(
                command.getOrderId(),
                command.getProductId(),
                command.getProductPrice(),
                command.getProductQuantity()
        );

        return paymentService.process(payment)
                .onErrorResume(
                        CreditCardProcessorUnavailableException.class,
                        e -> publishFailedPayment(command, e).then(Mono.empty())
                )
                .onErrorResume(
                        WebClientResponseException.class,
                        e -> publishFailedPayment(command, e).then(Mono.empty())
                )
                .flatMap(this::publishProcessedPayment)
                .then();
    }

    private Mono<Void> publishProcessedPayment(Payment processedPayment) {
        PaymentProcessedEvent event = new PaymentProcessedEvent(
                processedPayment.getOrderId(),
                processedPayment.getId()
        );
        return producerTemplate.send(
                paymentsEventsTopicName,
                processedPayment.getOrderId().toString(),
                event
        ).then();
    }

    private Mono<Void> publishFailedPayment(
            ProcessPaymentCommand command,
            Exception e
    ) {
        LOGGER.error(e.getLocalizedMessage(), e);
        PaymentFailedEvent event = new PaymentFailedEvent(
                command.getOrderId(),
                command.getProductId(),
                command.getProductQuantity()
        );
        return producerTemplate.send(
                paymentsEventsTopicName,
                command.getOrderId().toString(),
                event
        ).then();
    }

    private Mono<Void> publishToDlq(ConsumerRecord<String, Object> record) {
        Map<String, Object> payload = new HashMap<>();
        payload.put("topic", record.topic());
        payload.put("partition", record.partition());
        payload.put("offset", record.offset());
        payload.put("key", record.key());
        payload.put("value", record.value());
        String key = record.key() == null ? "unknown" : record.key();
        return producerTemplate.send(paymentsCommandsDlqTopicName, key, payload).then();
    }

    @Override
    public void start() {
        if (subscription == null || subscription.isDisposed()) {
            subscription = consume().subscribe();
        }
    }

    @Override
    public void stop() {
        if (subscription != null) {
            subscription.dispose();
        }
        running.set(false);
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }
}