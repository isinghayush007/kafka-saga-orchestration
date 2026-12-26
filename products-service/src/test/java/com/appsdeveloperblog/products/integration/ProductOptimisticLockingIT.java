package com.appsdeveloperblog.products.integration;

import com.appsdeveloperblog.products.dao.jpa.entity.ProductEntity;
import com.appsdeveloperblog.products.dao.jpa.repository.ProductRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.data.r2dbc.DataR2dbcTest;
import org.springframework.dao.OptimisticLockingFailureException;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.util.UUID;

@DataR2dbcTest
class ProductOptimisticLockingIT {

    @Autowired
    private ProductRepository productRepository;

    @Test
    void staleUpdate_isRejectedByOptimisticLocking() {
        ProductEntity product = new ProductEntity();
        product.setId(UUID.randomUUID());
        product.setName("Wireless Mouse");
        product.setPrice(new BigDecimal("29.99"));
        product.setQuantity(10);
        productRepository.save(product).block();

        ProductEntity first = productRepository.findById(product.getId()).block();
        ProductEntity second = productRepository.findById(product.getId()).block();

        first.setQuantity(5);
        productRepository.save(first).block();

        second.setQuantity(5);
        StepVerifier.create(productRepository.save(second))
                .expectError(OptimisticLockingFailureException.class)
                .verify();
    }
}