package com.appsdeveloperblog.products.service.handler;

import com.appsdeveloperblog.core.dto.Product;
import com.appsdeveloperblog.core.dto.commands.ReserveProductCommand;
import com.appsdeveloperblog.core.dto.events.CancelProductReservationCommand;
import com.appsdeveloperblog.core.dto.events.ProductReservationCancelledEvent;
import com.appsdeveloperblog.core.dto.events.ProductReservationFailedEvent;
import com.appsdeveloperblog.core.dto.events.ProductReservedEvent;
import com.appsdeveloperblog.products.service.ProductService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
import java.util.concurrent.atomic.AtomicBoolean;

@Component
public class ProductsCommandsConsumer implements SmartLifecycle {

    private static final Logger LOGGER = LoggerFactory.getLogger(ProductsCommandsConsumer.class);

    private final ReactiveKafkaConsumerTemplate<String, Object> consumerTemplate;
    private final ReactiveKafkaProducerTemplate<String, Object> producerTemplate;
    private final ProductService productService;
    private final String productEventsTopicName;

    private final AtomicBoolean running = new AtomicBoolean();
    private Disposable subscription;

    public ProductsCommandsConsumer(
            ReactiveKafkaConsumerTemplate<String, Object> consumerTemplate,
            ReactiveKafkaProducerTemplate<String, Object> producerTemplate,
            ProductService productService,
            @Value("${products.events.topic.name}") String productEventsTopicName
    ) {
        this.consumerTemplate = consumerTemplate;
        this.producerTemplate = producerTemplate;
        this.productService = productService;
        this.productEventsTopicName = productEventsTopicName;
    }

    Flux<Void> consume() {
        return consumerTemplate.receiveExactlyOnce(producerTemplate.transactionManager())
                .concatMap(batch -> batch
                        .concatMap(this::handleRecord)
                        .then(producerTemplate.transactionManager().<Void>commit()))
                .onErrorResume(error -> {
                    LOGGER.error("Product command batch failed", error);
                    return producerTemplate.transactionManager().<Void>abort()
                            .then(Mono.<Void>error(error));
                })
                .retryWhen(Retry.fixedDelay(Long.MAX_VALUE, Duration.ofSeconds(1))
                        .doBeforeRetry(signal -> LOGGER.warn(
                                "Retrying products command consumer",
                                signal.failure()
                        )))
                .doOnSubscribe(ignored -> running.set(true))
                .doFinally(ignored -> running.set(false));
    }

    Mono<Void> handleRecord(ConsumerRecord<String, Object> record) {
        if (record.value() instanceof ReserveProductCommand command) {
            return reserveProduct(command);
        }
        if (record.value() instanceof CancelProductReservationCommand command) {
            return cancelReservation(command);
        }
        LOGGER.warn("Ignoring unsupported product command payload: {}", record.value());
        return Mono.empty();
    }

    private Mono<Void> reserveProduct(ReserveProductCommand command) {
        Product desiredProduct = new Product(command.getProductId(), command.getProductQuantity());
        return productService.reserve(desiredProduct, command.getOrderId())
                .flatMap(reservedProduct -> publishReserved(command, reservedProduct))
                .onErrorResume(Exception.class, e -> publishFailed(command, e))
                .then();
    }

    private Mono<Void> publishReserved(ReserveProductCommand command, Product reservedProduct) {
        ProductReservedEvent event = new ProductReservedEvent(
                command.getOrderId(),
                command.getProductId(),
                reservedProduct.getPrice(),
                command.getProductQuantity()
        );
        return producerTemplate.send(productEventsTopicName, command.getOrderId().toString(), event).then();
    }

    private Mono<Void> publishFailed(ReserveProductCommand command, Exception e) {
        LOGGER.error(e.getLocalizedMessage(), e);
        ProductReservationFailedEvent event = new ProductReservationFailedEvent(
                command.getOrderId(),
                command.getProductId(),
                command.getProductQuantity()
        );
        return producerTemplate.send(productEventsTopicName, command.getOrderId().toString(), event).then();
    }

    private Mono<Void> cancelReservation(CancelProductReservationCommand command) {
        Product productToCancel = new Product(command.getProductId(), command.getProductQuantity());
        return productService.cancelReservation(productToCancel, command.getOrderId())
                .then(publishCancelled(command));
    }

    private Mono<Void> publishCancelled(CancelProductReservationCommand command) {
        ProductReservationCancelledEvent event = new ProductReservationCancelledEvent(
                command.getProductId(),
                command.getOrderId()
        );
        return producerTemplate.send(productEventsTopicName, command.getOrderId().toString(), event).then();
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