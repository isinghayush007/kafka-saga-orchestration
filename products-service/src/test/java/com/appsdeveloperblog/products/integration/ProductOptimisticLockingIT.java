package com.appsdeveloperblog.products.integration;

import com.appsdeveloperblog.products.dao.jpa.entity.ProductEntity;
import com.appsdeveloperblog.products.dao.jpa.repository.ProductRepository;
import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.orm.ObjectOptimisticLockingFailureException;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DataJpaTest
class ProductOptimisticLockingIT {

    @Autowired
    private ProductRepository productRepository;

    @Autowired
    private EntityManager entityManager;

    @Test
    void staleUpdate_isRejectedByOptimisticLocking() {
        ProductEntity product = new ProductEntity();
        product.setName("Wireless Mouse");
        product.setPrice(new BigDecimal("29.99"));
        product.setQuantity(10);
        product = productRepository.saveAndFlush(product);
        entityManager.clear();

        ProductEntity first = productRepository.findById(product.getId()).orElseThrow();
        entityManager.clear();
        ProductEntity second = productRepository.findById(product.getId()).orElseThrow();
        entityManager.clear();

        first.setQuantity(5);
        productRepository.saveAndFlush(first);

        second.setQuantity(5);
        assertThatThrownBy(() -> productRepository.saveAndFlush(second))
                .isInstanceOf(ObjectOptimisticLockingFailureException.class);
    }
}
