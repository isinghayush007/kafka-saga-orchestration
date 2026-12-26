package com.appsdeveloperblog.products.service;

import com.appsdeveloperblog.core.dto.Product;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.UUID;

public interface ProductService {
    Flux<Product> findAll();
    Mono<Product> reserve(Product desiredProduct, UUID orderId);
    Mono<Void> cancelReservation(Product productToCancel, UUID orderId);
    Mono<Product> save(Product product);
}
