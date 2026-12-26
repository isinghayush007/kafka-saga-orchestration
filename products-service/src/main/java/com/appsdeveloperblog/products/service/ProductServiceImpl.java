package com.appsdeveloperblog.products.service;

import com.appsdeveloperblog.core.dto.Product;
import com.appsdeveloperblog.core.exceptions.ProductInsufficientQuantityException;
import com.appsdeveloperblog.products.dao.jpa.entity.ProductEntity;
import com.appsdeveloperblog.products.dao.jpa.entity.ProductReservationEntity;
import com.appsdeveloperblog.products.dao.jpa.repository.ProductRepository;
import com.appsdeveloperblog.products.dao.jpa.repository.ProductReservationRepository;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.util.NoSuchElementException;
import java.util.UUID;

@Service
public class ProductServiceImpl implements ProductService {
    static final String RESERVED = "RESERVED";
    static final String CANCELLED = "CANCELLED";

    private static final int MAX_RESERVE_ATTEMPTS = 3;

    private final ProductRepository productRepository;
    private final ProductReservationRepository reservationRepository;
    private final TransactionalOperator transactionalOperator;

    public ProductServiceImpl(
            ProductRepository productRepository,
            ProductReservationRepository reservationRepository,
            TransactionalOperator transactionalOperator
    ) {
        this.productRepository = productRepository;
        this.reservationRepository = reservationRepository;
        this.transactionalOperator = transactionalOperator;
    }

    @Override
    public Flux<Product> findAll() {
        return productRepository.findAll().map(this::toProduct);
    }

    @Override
    public Mono<Product> reserve(Product desiredProduct, UUID orderId) {
        return Mono.defer(() -> reserveOnce(desiredProduct, orderId))
                .as(transactionalOperator::transactional)
                .retryWhen(Retry.max(MAX_RESERVE_ATTEMPTS - 1)
                        .filter(OptimisticLockingFailureException.class::isInstance));
    }

    private Mono<Product> reserveOnce(Product desiredProduct, UUID orderId) {
        return reservationRepository.findById(orderId)
                .flatMap(existing -> validateExistingReservation(existing, desiredProduct))
                .switchIfEmpty(Mono.defer(() -> reserveNew(desiredProduct, orderId)));
    }

    private Mono<Product> validateExistingReservation(
            ProductReservationEntity existing,
            Product desiredProduct
    ) {
        if (!RESERVED.equals(existing.getStatus())) {
            return Mono.error(new IllegalStateException(
                    "Reservation for order " + existing.getOrderId() + " is " + existing.getStatus()
            ));
        }
        if (!existing.getProductId().equals(desiredProduct.getId())
                || !existing.getQuantity().equals(desiredProduct.getQuantity())) {
            return Mono.error(new IllegalStateException(
                    "Reservation for order " + existing.getOrderId() + " does not match the command"
            ));
        }
        return productRepository.findById(existing.getProductId())
                .switchIfEmpty(Mono.error(new NoSuchElementException(
                        "Product not found: " + existing.getProductId()
                )))
                .map(productEntity -> toReservedProduct(productEntity, existing.getQuantity()));
    }

    private Mono<Product> reserveNew(Product desiredProduct, UUID orderId) {
        return productRepository.findById(desiredProduct.getId())
                .switchIfEmpty(Mono.error(new NoSuchElementException(
                        "Product not found: " + desiredProduct.getId()
                )))
                .flatMap(productEntity -> {
                    if (desiredProduct.getQuantity() > productEntity.getQuantity()) {
                        return Mono.error(new ProductInsufficientQuantityException(
                                productEntity.getId(), orderId
                        ));
                    }

                    productEntity.setQuantity(productEntity.getQuantity() - desiredProduct.getQuantity());
                    return productRepository.save(productEntity)
                            .then(insertReservation(orderId, desiredProduct))
                            .map(ignored -> toReservedProduct(productEntity, desiredProduct.getQuantity()));
                });
    }

    private Mono<ProductReservationEntity> insertReservation(UUID orderId, Product desiredProduct) {
        ProductReservationEntity reservation = new ProductReservationEntity();
        reservation.setOrderId(orderId);
        reservation.setProductId(desiredProduct.getId());
        reservation.setQuantity(desiredProduct.getQuantity());
        reservation.setStatus(RESERVED);
        return reservationRepository.save(reservation);
    }

    @Override
    public Mono<Void> cancelReservation(Product productToCancel, UUID orderId) {
        return Mono.defer(() -> cancelOnce(orderId))
                .as(transactionalOperator::transactional)
                .retryWhen(Retry.max(MAX_RESERVE_ATTEMPTS - 1)
                        .filter(OptimisticLockingFailureException.class::isInstance));
    }

    private Mono<Void> cancelOnce(UUID orderId) {
        return reservationRepository.findById(orderId)
                .flatMap(reservation -> {
                    if (!RESERVED.equals(reservation.getStatus())) {
                        return Mono.<Void>empty();
                    }
                    return productRepository.findById(reservation.getProductId())
                            .switchIfEmpty(Mono.error(new NoSuchElementException(
                                    "Product not found: " + reservation.getProductId()
                            )))
                            .flatMap(productEntity -> {
                                productEntity.setQuantity(
                                        productEntity.getQuantity() + reservation.getQuantity()
                                );
                                return productRepository.save(productEntity);
                            })
                            .then(Mono.defer(() -> {
                                reservation.setStatus(CANCELLED);
                                return reservationRepository.save(reservation).then();
                            }));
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