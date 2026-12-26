package com.appsdeveloperblog.products.service.handler;

import com.appsdeveloperblog.core.dto.Product;
import com.appsdeveloperblog.core.dto.commands.ReserveProductCommand;
import com.appsdeveloperblog.core.dto.events.CancelProductReservationCommand;
import com.appsdeveloperblog.core.dto.events.ProductReservationCancelledEvent;
import com.appsdeveloperblog.core.dto.events.ProductReservationFailedEvent;
import com.appsdeveloperblog.core.dto.events.ProductReservedEvent;
import com.appsdeveloperblog.core.exceptions.ProductInsufficientQuantityException;
import com.appsdeveloperblog.products.service.ProductService;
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
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ProductsCommandsConsumerTest {

    private static final String PRODUCTS_EVENTS_TOPIC = "products-events";

    @Mock
    private ReactiveKafkaConsumerTemplate<String, Object> consumerTemplate;

    @Mock
    private ReactiveKafkaProducerTemplate<String, Object> producerTemplate;

    @Mock
    private ProductService productService;

    private ProductsCommandsConsumer consumer;

    @BeforeEach
    void setUp() {
        consumer = new ProductsCommandsConsumer(
                consumerTemplate,
                producerTemplate,
                productService,
                PRODUCTS_EVENTS_TOPIC
        );
    }

    @Test
    void handleRecord_publishesProductReservedEvent_whenReservationSucceeds() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        ReserveProductCommand command = new ReserveProductCommand(orderId, productId, 3);
        Product reservedProduct = new Product(productId, "Wireless Mouse", new BigDecimal("29.99"), 3);
        when(productService.reserve(any(Product.class), eq(orderId))).thenReturn(Mono.just(reservedProduct));
        when(producerTemplate.send(eq(PRODUCTS_EVENTS_TOPIC), eq(orderId.toString()), any(ProductReservedEvent.class)))
                .thenReturn(Mono.empty());
        var record = new ConsumerRecord<String, Object>(
                "products-commands", 0, 0L, orderId.toString(), command
        );

        StepVerifier.create(consumer.handleRecord(record))
                .verifyComplete();

        var eventCaptor = ArgumentCaptor.forClass(ProductReservedEvent.class);
        verify(producerTemplate).send(
                eq(PRODUCTS_EVENTS_TOPIC), eq(orderId.toString()), eventCaptor.capture()
        );
        ProductReservedEvent event = eventCaptor.getValue();
        assertThat(event.getOrderId()).isEqualTo(orderId);
        assertThat(event.getProductId()).isEqualTo(productId);
        assertThat(event.getProductQuantity()).isEqualTo(3);
        assertThat(event.getProductPrice()).isEqualByComparingTo(new BigDecimal("29.99"));
    }

    @Test
    void handleRecord_publishesProductReservationFailedEvent_whenReservationFails() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        ReserveProductCommand command = new ReserveProductCommand(orderId, productId, 9999);
        when(productService.reserve(any(Product.class), eq(orderId)))
                .thenReturn(Mono.error(new ProductInsufficientQuantityException(productId, orderId)));
        when(producerTemplate.send(eq(PRODUCTS_EVENTS_TOPIC), eq(orderId.toString()), any(ProductReservationFailedEvent.class)))
                .thenReturn(Mono.empty());
        var record = new ConsumerRecord<String, Object>(
                "products-commands", 0, 0L, orderId.toString(), command
        );

        StepVerifier.create(consumer.handleRecord(record))
                .verifyComplete();

        var eventCaptor = ArgumentCaptor.forClass(ProductReservationFailedEvent.class);
        verify(producerTemplate).send(
                eq(PRODUCTS_EVENTS_TOPIC), eq(orderId.toString()), eventCaptor.capture()
        );
        ProductReservationFailedEvent event = eventCaptor.getValue();
        assertThat(event.getOrderId()).isEqualTo(orderId);
        assertThat(event.getProductId()).isEqualTo(productId);
        assertThat(event.getProductQuantity()).isEqualTo(9999);
    }

    @Test
    void handleRecord_cancelsReservationAndPublishesCancelledEvent() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        CancelProductReservationCommand command = new CancelProductReservationCommand(productId, orderId, 2);
        when(productService.cancelReservation(any(Product.class), eq(orderId))).thenReturn(Mono.empty());
        when(producerTemplate.send(eq(PRODUCTS_EVENTS_TOPIC), eq(orderId.toString()), any(ProductReservationCancelledEvent.class)))
                .thenReturn(Mono.empty());
        var record = new ConsumerRecord<String, Object>(
                "products-commands", 0, 0L, orderId.toString(), command
        );

        StepVerifier.create(consumer.handleRecord(record))
                .verifyComplete();

        verify(productService).cancelReservation(any(Product.class), eq(orderId));
        var eventCaptor = ArgumentCaptor.forClass(ProductReservationCancelledEvent.class);
        verify(producerTemplate).send(
                eq(PRODUCTS_EVENTS_TOPIC), eq(orderId.toString()), eventCaptor.capture()
        );
        ProductReservationCancelledEvent event = eventCaptor.getValue();
        assertThat(event.getOrderId()).isEqualTo(orderId);
        assertThat(event.getProductId()).isEqualTo(productId);
    }
}