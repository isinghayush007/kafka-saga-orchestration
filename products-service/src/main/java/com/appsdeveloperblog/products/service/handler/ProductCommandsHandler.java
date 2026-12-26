package com.appsdeveloperblog.products.service.handler;

import com.appsdeveloperblog.core.dto.Product;
import com.appsdeveloperblog.core.dto.commands.ReserveProductCommand;
import com.appsdeveloperblog.core.dto.events.CancelProductReservationCommand;
import com.appsdeveloperblog.core.dto.events.ProductReservationCancelledEvent;
import com.appsdeveloperblog.core.dto.events.ProductReservationFailedEvent;
import com.appsdeveloperblog.core.dto.events.ProductReservedEvent;
import com.appsdeveloperblog.products.service.ProductService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
@KafkaListener(topics = "${products.commands.topic.name}")
public class ProductCommandsHandler {

    private final ProductService productService;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String productEventsTopicName;

    private final Logger LOGGER = LoggerFactory.getLogger(this.getClass());

    public ProductCommandsHandler(
            ProductService productService,
            KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${products.events.topic.name}") String productEventsTopicName
    )  {
        this.productService = productService;
        this.kafkaTemplate = kafkaTemplate;
        this.productEventsTopicName = productEventsTopicName;
    }

    @KafkaHandler
    public void handleCommand(@Payload ReserveProductCommand command) {
        try {
            Product desiredProduct = new Product(command.getProductId(), command.getProductQuantity());
            // ponytail: Kafka listener is still imperative; a reactive consumer will remove this bridge.
            Product reservedProduct = productService.reserve(desiredProduct, command.getOrderId()).block();
            ProductReservedEvent productReservedEvent = new ProductReservedEvent(
                    command.getOrderId(),
                    command.getProductId(),
                    reservedProduct.getPrice(),
                    command.getProductQuantity()
            );

            kafkaTemplate.send(productEventsTopicName, command.getOrderId().toString(), productReservedEvent);
        } catch (Exception e) {
            LOGGER.error(e.getLocalizedMessage(), e);
            ProductReservationFailedEvent productReservationFailedEvent = new ProductReservationFailedEvent(
                    command.getOrderId(),
                    command.getProductId(),
                    command.getProductQuantity()
            );

            kafkaTemplate.send(productEventsTopicName, command.getOrderId().toString(), productReservationFailedEvent);
        }
    }

    @KafkaHandler
    public void handleCommand(@Payload CancelProductReservationCommand command) {
        Product productToCancel = new Product(command.getProductId(), command.getProductQuantity());
        // ponytail: Kafka listener is still imperative; a reactive consumer will remove this bridge.
        productService.cancelReservation(productToCancel, command.getOrderId()).block();

        ProductReservationCancelledEvent productReservationCancelledEvent = new ProductReservationCancelledEvent(
                command.getProductId(),
                command.getOrderId()
        );

        kafkaTemplate.send(productEventsTopicName, command.getOrderId().toString(), productReservationCancelledEvent);
    }
}
