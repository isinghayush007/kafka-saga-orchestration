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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.core.reactive.ReactiveKafkaConsumerTemplate;
import org.springframework.kafka.core.reactive.ReactiveKafkaProducerTemplate;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
public class OrdersKafkaConsumer implements SmartLifecycle {

    private static final Logger LOGGER = LoggerFactory.getLogger(OrdersKafkaConsumer.class);

    private final ReactiveKafkaConsumerTemplate<String, Object> consumerTemplate;
    private final ReactiveKafkaProducerTemplate<String, Object> producerTemplate;
    private final OrderService orderService;
    private final OrderHistoryService orderHistoryService;
    private final String ordersEventsTopicName;
    private final String ordersCommandsTopicName;
    private final String productsCommandsTopicName;
    private final String paymentsCommandsTopicName;
    private final String ordersCommandsDlqTopicName;

    private final AtomicBoolean running = new AtomicBoolean();
    private Disposable subscription;

    public OrdersKafkaConsumer(
            ReactiveKafkaConsumerTemplate<String, Object> consumerTemplate,
            @Qualifier("ordersConsumerProducerTemplate")
            ReactiveKafkaProducerTemplate<String, Object> producerTemplate,
            OrderService orderService,
            OrderHistoryService orderHistoryService,
            @Value("${orders.events.topic.name}") String ordersEventsTopicName,
            @Value("${orders.commands.topic.name}") String ordersCommandsTopicName,
            @Value("${products.commands.topic.name}") String productsCommandsTopicName,
            @Value("${payments.commands.topic.name}") String paymentsCommandsTopicName,
            @Value("${orders.commands.dlq.topic.name}") String ordersCommandsDlqTopicName
    ) {
        this.consumerTemplate = consumerTemplate;
        this.producerTemplate = producerTemplate;
        this.orderService = orderService;
        this.orderHistoryService = orderHistoryService;
        this.ordersEventsTopicName = ordersEventsTopicName;
        this.ordersCommandsTopicName = ordersCommandsTopicName;
        this.productsCommandsTopicName = productsCommandsTopicName;
        this.paymentsCommandsTopicName = paymentsCommandsTopicName;
        this.ordersCommandsDlqTopicName = ordersCommandsDlqTopicName;
    }

    Flux<Void> consume() {
        return consumerTemplate.receiveExactlyOnce(producerTemplate.transactionManager())
                .concatMap(batch -> batch
                        .concatMap(this::handleRecord)
                        .then(producerTemplate.transactionManager().<Void>commit()))
                .onErrorResume(error -> {
                    LOGGER.error("Order batch failed", error);
                    return producerTemplate.transactionManager().<Void>abort()
                            .then(Mono.<Void>error(error));
                })
                .retryWhen(Retry.fixedDelay(Long.MAX_VALUE, Duration.ofSeconds(1))
                        .doBeforeRetry(signal -> LOGGER.warn(
                                "Retrying order consumer",
                                signal.failure()
                        )))
                .doOnSubscribe(ignored -> running.set(true))
                .doFinally(ignored -> running.set(false));
    }

    Mono<Void> handleRecord(ConsumerRecord<String, Object> record) {
        return Mono.defer(() -> dispatch(record))
                .onErrorResume(error -> {
                    if (!isPermanent(error)) {
                        return Mono.error(error);
                    }
                    LOGGER.warn("Sending order payload to DLQ after permanent failure: {}", record.value(), error);
                    return publishToDlq(record);
                });
    }

    private Mono<Void> dispatch(ConsumerRecord<String, Object> record) {
        Object payload = record.value();
        if (payload instanceof OrderCreatedEvent event) {
            ReserveProductCommand command = new ReserveProductCommand(
                    event.getOrderId(),
                    event.getProductId(),
                    event.getProductQuantity()
            );
            return send(productsCommandsTopicName, event.getOrderId(), command)
                    .then(orderHistoryService.add(event.getOrderId(), OrderStatus.CREATED));
        }
        if (payload instanceof ProductReservedEvent event) {
            ProcessPaymentCommand command = new ProcessPaymentCommand(
                    event.getOrderId(),
                    event.getProductId(),
                    event.getProductPrice(),
                    event.getProductQuantity()
            );
            return send(paymentsCommandsTopicName, event.getOrderId(), command);
        }
        if (payload instanceof PaymentProcessedEvent event) {
            return send(
                    ordersCommandsTopicName,
                    event.getOrderId(),
                    new ApproveOrderCommand(event.getOrderId())
            );
        }
        if (payload instanceof OrderApprovedEvent event) {
            return orderHistoryService.add(event.getOrderId(), OrderStatus.APPROVED);
        }
        if (payload instanceof PaymentFailedEvent event) {
            CancelProductReservationCommand command = new CancelProductReservationCommand(
                    event.getproductId(),
                    event.getOrderId(),
                    event.getProductQuantity()
            );
            return send(productsCommandsTopicName, event.getOrderId(), command);
        }
        if (payload instanceof ProductReservationCancelledEvent event) {
            return send(
                    ordersCommandsTopicName,
                    event.getOrderId(),
                    new RejectOrderCommand(event.getOrderId())
            ).then(orderHistoryService.add(event.getOrderId(), OrderStatus.REJECTED));
        }
        if (payload instanceof ProductReservationFailedEvent event) {
            return send(
                    ordersCommandsTopicName,
                    event.getOrderId(),
                    new RejectOrderCommand(event.getOrderId())
            ).then(orderHistoryService.add(event.getOrderId(), OrderStatus.REJECTED));
        }
        if (payload instanceof ApproveOrderCommand command) {
            return orderService.approveOrder(command.getOrderId())
                    .then(send(
                            ordersEventsTopicName,
                            command.getOrderId(),
                            new OrderApprovedEvent(command.getOrderId())
                    ));
        }
        if (payload instanceof RejectOrderCommand command) {
            return orderService.rejectOrder(command.getOrderId()).then();
        }
        LOGGER.warn("Sending unsupported order payload to DLQ: {}", payload);
        return publishToDlq(record);
    }

    private boolean isPermanent(Throwable error) {
        return error instanceof NullPointerException
                || error instanceof IllegalArgumentException
                || error instanceof NoSuchElementException;
    }

    private Mono<Void> send(String topic, UUID orderId, Object payload) {
        return producerTemplate.send(topic, orderId.toString(), payload).then();
    }

    private Mono<Void> publishToDlq(ConsumerRecord<String, Object> record) {
        Map<String, Object> payload = new HashMap<>();
        payload.put("topic", record.topic());
        payload.put("partition", record.partition());
        payload.put("offset", record.offset());
        payload.put("key", record.key());
        payload.put("value", record.value());
        Map<String, String> headers = new HashMap<>();
        record.headers().forEach(header -> headers.put(
                header.key(),
                header.value() == null ? null : Base64.getEncoder().encodeToString(header.value())
        ));
        payload.put("headers", headers);
        String key = record.key() == null ? "unknown" : record.key();
        return producerTemplate.send(ordersCommandsDlqTopicName, key, payload).then();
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