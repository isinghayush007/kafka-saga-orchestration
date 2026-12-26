package com.appsdeveloperblog.orders.web.controller;

import com.appsdeveloperblog.core.dto.Order;
import com.appsdeveloperblog.core.types.OrderStatus;
import com.appsdeveloperblog.orders.dto.CreateOrderRequest;
import com.appsdeveloperblog.orders.dto.CreateOrderResponse;
import com.appsdeveloperblog.orders.dto.OrderHistory;
import com.appsdeveloperblog.orders.dto.OrderHistoryResponse;
import com.appsdeveloperblog.orders.service.OrderHistoryService;
import com.appsdeveloperblog.orders.service.OrderService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.WebFluxTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.sql.Timestamp;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@WebFluxTest(OrdersController.class)
class OrdersControllerTest {

    @Autowired
    private WebTestClient webTestClient;

    @MockBean
    private OrderService orderService;

    @MockBean
    private OrderHistoryService orderHistoryService;

    @Test
    void placeOrder_returnsAcceptedOrder() {
        UUID orderId = UUID.randomUUID();
        UUID customerId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        when(orderService.placeOrder(any(Order.class)))
                .thenReturn(Mono.just(new Order(orderId, customerId, productId, 2, OrderStatus.CREATED)));
        var request = new CreateOrderRequest(customerId, productId, 2);

        webTestClient.post()
                .uri("/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isAccepted()
                .expectBody(CreateOrderResponse.class)
                .value(response -> {
                    assertThat(response.getOrderId()).isEqualTo(orderId);
                    assertThat(response.getCustomerId()).isEqualTo(customerId);
                    assertThat(response.getProductId()).isEqualTo(productId);
                    assertThat(response.getProductQuantity()).isEqualTo(2);
                    assertThat(response.getStatus()).isEqualTo(OrderStatus.CREATED);
                });
    }

    @Test
    void placeOrder_returnsBadRequest_whenQuantityIsNotPositive() {
        var request = new CreateOrderRequest(UUID.randomUUID(), UUID.randomUUID(), 0);

        webTestClient.post()
                .uri("/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isBadRequest();
    }

    @Test
    void getOrderHistory_returnsHistoryEntries() {
        UUID orderId = UUID.randomUUID();
        OrderHistory history = new OrderHistory();
        history.setId(UUID.randomUUID());
        history.setOrderId(orderId);
        history.setStatus(OrderStatus.CREATED);
        history.setCreatedAt(new Timestamp(0));
        when(orderHistoryService.findByOrderId(orderId)).thenReturn(Flux.just(history));

        webTestClient.get()
                .uri("/orders/{orderId}/history", orderId)
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(OrderHistoryResponse.class)
                .hasSize(1)
                .value(entries -> {
                    assertThat(entries.get(0).getOrderId()).isEqualTo(orderId);
                    assertThat(entries.get(0).getStatus()).isEqualTo(OrderStatus.CREATED);
                });
    }
}
