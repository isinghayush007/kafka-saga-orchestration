package com.appsdeveloperblog.products.service;

import com.appsdeveloperblog.core.dto.Product;
import com.appsdeveloperblog.core.exceptions.ProductInsufficientQuantityException;
import com.appsdeveloperblog.products.dao.jpa.entity.ProductEntity;
import com.appsdeveloperblog.products.dao.jpa.repository.ProductRepository;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.util.NoSuchElementException;
import java.util.UUID;

@Service
public class ProductServiceImpl implements ProductService {
    private static final int MAX_RESERVE_ATTEMPTS = 3;

    private final ProductRepository productRepository;

    public ProductServiceImpl(ProductRepository productRepository) {
        this.productRepository = productRepository;
    }

    @Override
    public Flux<Product> findAll() {
        return productRepository.findAll().map(this::toProduct);
    }

    @Override
    public Mono<Product> reserve(Product desiredProduct, UUID orderId) {
        return Mono.defer(() -> reserveOnce(desiredProduct, orderId))
                .retryWhen(Retry.max(MAX_RESERVE_ATTEMPTS - 1)
                        .filter(OptimisticLockingFailureException.class::isInstance));
    }

    private Mono<Product> reserveOnce(Product desiredProduct, UUID orderId) {
        return productRepository.findById(desiredProduct.getId())
                .switchIfEmpty(Mono.error(new NoSuchElementException("Product not found: " + desiredProduct.getId())))
                .flatMap(productEntity -> {
                    if (desiredProduct.getQuantity() > productEntity.getQuantity()) {
                        return Mono.error(new ProductInsufficientQuantityException(productEntity.getId(), orderId));
                    }

                    productEntity.setQuantity(productEntity.getQuantity() - desiredProduct.getQuantity());
                    return productRepository.save(productEntity)
                            .map(saved -> toReservedProduct(saved, desiredProduct.getQuantity()));
                });
    }

    @Override
    public Mono<Void> cancelReservation(Product productToCancel, UUID orderId) {
        return productRepository.findById(productToCancel.getId())
                .switchIfEmpty(Mono.error(new NoSuchElementException("Product not found: " + productToCancel.getId())))
                .flatMap(productEntity -> {
                    productEntity.setQuantity(productEntity.getQuantity() + productToCancel.getQuantity());
                    return productRepository.save(productEntity);
                })
                .then();
    }

    @Override
    public Mono<Product> save(Product product) {
        ProductEntity productEntity = new ProductEntity();
        productEntity.setId(UUID.randomUUID());
        productEntity.setName(product.getName());
        productEntity.setPrice(product.getPrice());
        productEntity.setQuantity(product.getQuantity());

        return productRepository.save(productEntity).map(this::toProduct);
    }

    private Product toProduct(ProductEntity entity) {
        return new Product(entity.getId(), entity.getName(), entity.getPrice(), entity.getQuantity());
    }

    private Product toReservedProduct(ProductEntity entity, Integer quantity) {
        var product = toProduct(entity);
        product.setQuantity(quantity);
        return product;
    }
}