package com.appsdeveloperblog.products.web.controller;

import com.appsdeveloperblog.core.dto.Product;
import com.appsdeveloperblog.products.dto.ProductCreationRequest;
import com.appsdeveloperblog.products.dto.ProductCreationResponse;
import com.appsdeveloperblog.products.service.ProductService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.WebFluxTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@WebFluxTest(ProductsController.class)
class ProductsControllerTest {

    @Autowired
    private WebTestClient webTestClient;

    @MockBean
    private ProductService productService;

    @Test
    void findAll_returnsProducts() {
        when(productService.findAll()).thenReturn(Flux.just(
                new Product(UUID.randomUUID(), "Wireless Mouse", new BigDecimal("29.99"), 10)
        ));

        webTestClient.get()
                .uri("/products")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(Product.class)
                .hasSize(1)
                .value(products -> assertThat(products.get(0).getName()).isEqualTo("Wireless Mouse"));
    }

    @Test
    void save_returnsCreatedProduct() {
        UUID productId = UUID.randomUUID();
        when(productService.save(any(Product.class)))
                .thenReturn(Mono.just(new Product(productId, "Wireless Mouse", new BigDecimal("29.99"), 5)));
        var request = new ProductCreationRequest("Wireless Mouse", new BigDecimal("29.99"), 5);

        webTestClient.post()
                .uri("/products")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isCreated()
                .expectBody(ProductCreationResponse.class)
                .value(response -> {
                    assertThat(response.getId()).isEqualTo(productId);
                    assertThat(response.getName()).isEqualTo("Wireless Mouse");
                    assertThat(response.getQuantity()).isEqualTo(5);
                });
    }

    @Test
    void save_returnsBadRequest_whenNameIsBlank() {
        var request = new ProductCreationRequest("", new BigDecimal("29.99"), 5);

        webTestClient.post()
                .uri("/products")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isBadRequest();
    }
}
