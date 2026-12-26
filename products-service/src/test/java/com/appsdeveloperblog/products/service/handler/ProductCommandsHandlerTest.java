package com.appsdeveloperblog.products.service.handler;

import com.appsdeveloperblog.core.dto.Product;
import com.appsdeveloperblog.core.dto.commands.ReserveProductCommand;
import com.appsdeveloperblog.core.dto.events.CancelProductReservationCommand;
import com.appsdeveloperblog.core.dto.events.ProductReservationCancelledEvent;
import com.appsdeveloperblog.core.dto.events.ProductReservationFailedEvent;
import com.appsdeveloperblog.core.dto.events.ProductReservedEvent;
import com.appsdeveloperblog.core.exceptions.ProductInsufficientQuantityException;
import com.appsdeveloperblog.products.service.ProductService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ProductCommandsHandlerTest {

    private static final String PRODUCTS_EVENTS_TOPIC = "products-events";

    @Mock
    private ProductService productService;

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    private ProductCommandsHandler handler;

    @BeforeEach
    void setUp() {
        handler = new ProductCommandsHandler(productService, kafkaTemplate, PRODUCTS_EVENTS_TOPIC);
    }

    @Test
    void handleReserveProductCommand_publishesProductReservedEvent_whenReservationSucceeds() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        ReserveProductCommand command = new ReserveProductCommand(orderId, productId, 3);
        Product reservedProduct = new Product(productId, "Wireless Mouse", new BigDecimal("29.99"), 3);
        when(productService.reserve(org.mockito.ArgumentMatchers.any(Product.class), org.mockito.ArgumentMatchers.eq(orderId)))
                .thenReturn(Mono.just(reservedProduct));

        handler.handleCommand(command);

        var eventCaptor = org.mockito.ArgumentCaptor.forClass(ProductReservedEvent.class);
        verify(kafkaTemplate).send(org.mockito.ArgumentMatchers.eq(PRODUCTS_EVENTS_TOPIC), org.mockito.ArgumentMatchers.eq(orderId.toString()), eventCaptor.capture());
        ProductReservedEvent event = eventCaptor.getValue();
        assertThat(event.getOrderId()).isEqualTo(orderId);
        assertThat(event.getProductId()).isEqualTo(productId);
        assertThat(event.getProductQuantity()).isEqualTo(3);
        assertThat(event.getProductPrice()).isEqualTo(new BigDecimal("29.99"));
    }

    @Test
    void handleReserveProductCommand_publishesProductReservationFailedEvent_whenReservationThrows() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        ReserveProductCommand command = new ReserveProductCommand(orderId, productId, 9999);
        when(productService.reserve(org.mockito.ArgumentMatchers.any(Product.class), org.mockito.ArgumentMatchers.eq(orderId)))
                .thenReturn(Mono.error(new ProductInsufficientQuantityException(productId, orderId)));

        handler.handleCommand(command);

        var eventCaptor = org.mockito.ArgumentCaptor.forClass(ProductReservationFailedEvent.class);
        verify(kafkaTemplate).send(org.mockito.ArgumentMatchers.eq(PRODUCTS_EVENTS_TOPIC), org.mockito.ArgumentMatchers.eq(orderId.toString()), eventCaptor.capture());
        ProductReservationFailedEvent event = eventCaptor.getValue();
        assertThat(event.getOrderId()).isEqualTo(orderId);
        assertThat(event.getProductId()).isEqualTo(productId);
        assertThat(event.getProductQuantity()).isEqualTo(9999);
    }

    @Test
    void handleCancelProductReservationCommand_cancelsReservationAndPublishesCancelledEvent() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        CancelProductReservationCommand command = new CancelProductReservationCommand(productId, orderId, 2);
        when(productService.cancelReservation(org.mockito.ArgumentMatchers.any(Product.class), org.mockito.ArgumentMatchers.eq(orderId)))
                .thenReturn(Mono.empty());

        handler.handleCommand(command);

        verify(productService).cancelReservation(org.mockito.ArgumentMatchers.any(Product.class), org.mockito.ArgumentMatchers.eq(orderId));
        var eventCaptor = org.mockito.ArgumentCaptor.forClass(ProductReservationCancelledEvent.class);
        verify(kafkaTemplate).send(org.mockito.ArgumentMatchers.eq(PRODUCTS_EVENTS_TOPIC), org.mockito.ArgumentMatchers.eq(orderId.toString()), eventCaptor.capture());
        ProductReservationCancelledEvent event = eventCaptor.getValue();
        assertThat(event.getOrderId()).isEqualTo(orderId);
        assertThat(event.getProductId()).isEqualTo(productId);
        verifyNoMoreInteractions(kafkaTemplate);
    }
}