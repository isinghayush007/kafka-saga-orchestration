package com.appsdeveloperblog.products.service;

import com.appsdeveloperblog.core.dto.Product;
import com.appsdeveloperblog.core.exceptions.ProductInsufficientQuantityException;
import com.appsdeveloperblog.products.dao.jpa.entity.ProductEntity;
import com.appsdeveloperblog.products.dao.jpa.repository.ProductRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.orm.ObjectOptimisticLockingFailureException;

import java.math.BigDecimal;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ProductServiceImplTest {

    @Mock
    private ProductRepository productRepository;

    private ProductServiceImpl productService;

    @org.junit.jupiter.api.BeforeEach
    void setUp() {
        productService = new ProductServiceImpl(productRepository);
    }

    private ProductEntity entityWith(UUID id, String name, BigDecimal price, int quantity) {
        ProductEntity entity = new ProductEntity();
        entity.setId(id);
        entity.setName(name);
        entity.setPrice(price);
        entity.setQuantity(quantity);
        return entity;
    }

    @Test
    void reserve_decrementsStockAndReturnsReservedQuantity_whenStockIsSufficient() {
        UUID productId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        ProductEntity entity = entityWith(productId, "Wireless Mouse", new BigDecimal("29.99"), 100);
        when(productRepository.findById(productId)).thenReturn(Optional.of(entity));

        Product reserved = productService.reserve(new Product(productId, 5), orderId);

        assertThat(entity.getQuantity()).isEqualTo(95);
        assertThat(reserved.getQuantity()).isEqualTo(5);
        assertThat(reserved.getId()).isEqualTo(productId);
        assertThat(reserved.getPrice()).isEqualTo(new BigDecimal("29.99"));
        verify(productRepository).save(entity);
    }

    @Test
    void reserve_retriesWithFreshStock_whenFirstSaveHasOptimisticLockConflict() {
        UUID productId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        ProductEntity first = entityWith(productId, "Wireless Mouse", new BigDecimal("29.99"), 10);
        ProductEntity second = entityWith(productId, "Wireless Mouse", new BigDecimal("29.99"), 10);
        when(productRepository.findById(productId)).thenReturn(Optional.of(first), Optional.of(second));
        when(productRepository.save(first))
                .thenThrow(new ObjectOptimisticLockingFailureException(ProductEntity.class, productId));
        when(productRepository.save(second)).thenReturn(second);

        Product reserved = productService.reserve(new Product(productId, 5), orderId);

        assertThat(reserved.getQuantity()).isEqualTo(5);
        verify(productRepository, times(2)).findById(productId);
        verify(productRepository).save(first);
        verify(productRepository).save(second);
    }

    @Test
    void reserve_throwsProductInsufficientQuantityException_whenDesiredQuantityExceedsStock() {
        UUID productId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        ProductEntity entity = entityWith(productId, "Wireless Mouse", new BigDecimal("29.99"), 2);
        when(productRepository.findById(productId)).thenReturn(Optional.of(entity));

        assertThatThrownBy(() -> productService.reserve(new Product(productId, 5), orderId))
                .isInstanceOf(ProductInsufficientQuantityException.class);

        assertThat(entity.getQuantity()).isEqualTo(2);
        verify(productRepository, never()).save(entity);
    }

    @Test
    void reserve_throwsNoSuchElementException_whenProductDoesNotExist() {
        UUID productId = UUID.randomUUID();
        when(productRepository.findById(productId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> productService.reserve(new Product(productId, 1), UUID.randomUUID()))
                .isInstanceOf(NoSuchElementException.class);
    }

    @Test
    void cancelReservation_incrementsStockBackByCancelledQuantity() {
        UUID productId = UUID.randomUUID();
        ProductEntity entity = entityWith(productId, "Wireless Mouse", new BigDecimal("29.99"), 90);
        when(productRepository.findById(productId)).thenReturn(Optional.of(entity));

        productService.cancelReservation(new Product(productId, 10), UUID.randomUUID());

        assertThat(entity.getQuantity()).isEqualTo(100);
        ArgumentCaptor<ProductEntity> savedCaptor = ArgumentCaptor.forClass(ProductEntity.class);
        verify(productRepository).save(savedCaptor.capture());
        assertThat(savedCaptor.getValue().getQuantity()).isEqualTo(100);
    }
}