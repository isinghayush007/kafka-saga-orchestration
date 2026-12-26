package com.appsdeveloperblog.products.service;

import com.appsdeveloperblog.core.dto.Product;
import com.appsdeveloperblog.core.exceptions.ProductInsufficientQuantityException;
import com.appsdeveloperblog.products.dao.jpa.entity.ProductEntity;
import com.appsdeveloperblog.products.dao.jpa.entity.ProductReservationEntity;
import com.appsdeveloperblog.products.dao.jpa.repository.ProductRepository;
import com.appsdeveloperblog.products.dao.jpa.repository.ProductReservationRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.util.NoSuchElementException;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ProductServiceImplTest {

    @Mock
    private ProductRepository productRepository;

    @Mock
    private ProductReservationRepository reservationRepository;

    @Mock
    private TransactionalOperator transactionalOperator;

    private ProductServiceImpl productService;

    @BeforeEach
    void setUp() {
        when(transactionalOperator.transactional(any(Mono.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
        productService = new ProductServiceImpl(
                productRepository,
                reservationRepository,
                transactionalOperator
        );
    }

    private ProductEntity entityWith(UUID id, String name, BigDecimal price, int quantity) {
        ProductEntity entity = new ProductEntity();
        entity.setId(id);
        entity.setName(name);
        entity.setPrice(price);
        entity.setQuantity(quantity);
        return entity;
    }

    private ProductReservationEntity reservation(
            UUID orderId,
            UUID productId,
            int quantity,
            String status
    ) {
        ProductReservationEntity reservation = new ProductReservationEntity();
        reservation.setOrderId(orderId);
        reservation.setProductId(productId);
        reservation.setQuantity(quantity);
        reservation.setStatus(status);
        return reservation;
    }

    @Test
    void reserve_decrementsStockAndReturnsReservedQuantity_whenStockIsSufficient() {
        UUID productId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        ProductEntity entity = entityWith(productId, "Wireless Mouse", new BigDecimal("29.99"), 100);
        when(reservationRepository.findById(orderId)).thenReturn(Mono.empty());
        when(productRepository.findById(productId)).thenReturn(Mono.just(entity));
        when(productRepository.save(entity)).thenReturn(Mono.just(entity));
        when(reservationRepository.save(any(ProductReservationEntity.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));

        StepVerifier.create(productService.reserve(new Product(productId, 5), orderId))
                .assertNext(reserved -> {
                    assertThat(entity.getQuantity()).isEqualTo(95);
                    assertThat(reserved.getQuantity()).isEqualTo(5);
                    assertThat(reserved.getId()).isEqualTo(productId);
                    assertThat(reserved.getPrice()).isEqualTo(new BigDecimal("29.99"));
                })
                .verifyComplete();

        verify(productRepository).save(entity);
        ArgumentCaptor<ProductReservationEntity> reservationCaptor =
                ArgumentCaptor.forClass(ProductReservationEntity.class);
        verify(reservationRepository).save(reservationCaptor.capture());
        assertThat(reservationCaptor.getValue().getOrderId()).isEqualTo(orderId);
        assertThat(reservationCaptor.getValue().getProductId()).isEqualTo(productId);
        assertThat(reservationCaptor.getValue().getQuantity()).isEqualTo(5);
        assertThat(reservationCaptor.getValue().getStatus()).isEqualTo(ProductServiceImpl.RESERVED);
    }

    @Test
    void reserve_retriesWithFreshStock_whenFirstSaveHasOptimisticLockConflict() {
        UUID productId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        ProductEntity first = entityWith(productId, "Wireless Mouse", new BigDecimal("29.99"), 10);
        ProductEntity second = entityWith(productId, "Wireless Mouse", new BigDecimal("29.99"), 10);
        when(reservationRepository.findById(orderId)).thenReturn(Mono.empty());
        when(productRepository.findById(productId)).thenReturn(Mono.just(first), Mono.just(second));
        when(productRepository.save(first))
                .thenReturn(Mono.error(new OptimisticLockingFailureException("conflict")));
        when(productRepository.save(second)).thenReturn(Mono.just(second));
        when(reservationRepository.save(any(ProductReservationEntity.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));

        StepVerifier.create(productService.reserve(new Product(productId, 5), orderId))
                .assertNext(reserved -> assertThat(reserved.getQuantity()).isEqualTo(5))
                .verifyComplete();

        verify(productRepository, times(2)).findById(productId);
        verify(productRepository).save(first);
        verify(productRepository).save(second);
    }

    @Test
    void reserve_throwsProductInsufficientQuantityException_whenDesiredQuantityExceedsStock() {
        UUID productId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        ProductEntity entity = entityWith(productId, "Wireless Mouse", new BigDecimal("29.99"), 2);
        when(reservationRepository.findById(orderId)).thenReturn(Mono.empty());
        when(productRepository.findById(productId)).thenReturn(Mono.just(entity));

        StepVerifier.create(productService.reserve(new Product(productId, 5), orderId))
                .expectError(ProductInsufficientQuantityException.class)
                .verify();

        assertThat(entity.getQuantity()).isEqualTo(2);
        verify(productRepository, never()).save(entity);
        verify(reservationRepository, never()).save(any());
    }

    @Test
    void reserve_throwsNoSuchElementException_whenProductDoesNotExist() {
        UUID productId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        when(reservationRepository.findById(orderId)).thenReturn(Mono.empty());
        when(productRepository.findById(productId)).thenReturn(Mono.empty());

        StepVerifier.create(productService.reserve(new Product(productId, 1), orderId))
                .expectError(NoSuchElementException.class)
                .verify();
    }

    @Test
    void reserve_doesNotMutateStock_whenReservationAlreadyExists() {
        UUID productId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        ProductEntity entity = entityWith(productId, "Wireless Mouse", new BigDecimal("29.99"), 95);
        ProductReservationEntity existing =
                reservation(orderId, productId, 5, ProductServiceImpl.RESERVED);
        when(reservationRepository.findById(orderId)).thenReturn(Mono.just(existing));
        when(productRepository.findById(productId)).thenReturn(Mono.just(entity));

        StepVerifier.create(productService.reserve(new Product(productId, 5), orderId))
                .assertNext(reserved -> {
                    assertThat(reserved.getId()).isEqualTo(productId);
                    assertThat(reserved.getQuantity()).isEqualTo(5);
                    assertThat(reserved.getPrice()).isEqualByComparingTo(new BigDecimal("29.99"));
                })
                .verifyComplete();

        assertThat(entity.getQuantity()).isEqualTo(95);
        verify(productRepository, never()).save(any());
        verify(reservationRepository, never()).save(any());
    }

    @Test
    void reserve_fails_whenExistingReservationIsCancelled() {
        UUID productId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        ProductReservationEntity existing =
                reservation(orderId, productId, 5, ProductServiceImpl.CANCELLED);
        when(reservationRepository.findById(orderId)).thenReturn(Mono.just(existing));

        StepVerifier.create(productService.reserve(new Product(productId, 5), orderId))
                .expectError(IllegalStateException.class)
                .verify();

        verifyNoInteractions(productRepository);
        verify(reservationRepository, never()).save(any());
    }

    @Test
    void reserve_fails_whenExistingReservationHasDifferentQuantity() {
        UUID productId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        ProductReservationEntity existing =
                reservation(orderId, productId, 5, ProductServiceImpl.RESERVED);
        when(reservationRepository.findById(orderId)).thenReturn(Mono.just(existing));

        StepVerifier.create(productService.reserve(new Product(productId, 4), orderId))
                .expectError(IllegalStateException.class)
                .verify();

        verifyNoInteractions(productRepository);
        verify(reservationRepository, never()).save(any());
    }

    @Test
    void reserve_fails_whenExistingReservationIsForDifferentProduct() {
        UUID productId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        ProductReservationEntity existing =
                reservation(orderId, productId, 5, ProductServiceImpl.RESERVED);
        when(reservationRepository.findById(orderId)).thenReturn(Mono.just(existing));

        StepVerifier.create(productService.reserve(new Product(UUID.randomUUID(), 5), orderId))
                .expectError(IllegalStateException.class)
                .verify();

        verifyNoInteractions(productRepository);
        verify(reservationRepository, never()).save(any());
    }

    @Test
    void cancelReservation_incrementsStockBackByCancelledQuantity() {
        UUID productId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        ProductEntity entity = entityWith(productId, "Wireless Mouse", new BigDecimal("29.99"), 90);
        ProductReservationEntity existing =
                reservation(orderId, productId, 10, ProductServiceImpl.RESERVED);
        when(reservationRepository.findById(orderId)).thenReturn(Mono.just(existing));
        when(productRepository.findById(productId)).thenReturn(Mono.just(entity));
        when(productRepository.save(entity)).thenReturn(Mono.just(entity));
        when(reservationRepository.save(existing)).thenReturn(Mono.just(existing));

        StepVerifier.create(productService.cancelReservation(new Product(productId, 10), orderId))
                .verifyComplete();

        assertThat(entity.getQuantity()).isEqualTo(100);
        assertThat(existing.getStatus()).isEqualTo(ProductServiceImpl.CANCELLED);
        ArgumentCaptor<ProductEntity> savedCaptor = ArgumentCaptor.forClass(ProductEntity.class);
        verify(productRepository).save(savedCaptor.capture());
        assertThat(savedCaptor.getValue().getQuantity()).isEqualTo(100);
        verify(reservationRepository).save(existing);
    }

    @Test
    void cancelReservation_doesNotMutateStock_whenReservationAlreadyCancelled() {
        UUID productId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        ProductReservationEntity existing =
                reservation(orderId, productId, 10, ProductServiceImpl.CANCELLED);
        when(reservationRepository.findById(orderId)).thenReturn(Mono.just(existing));

        StepVerifier.create(productService.cancelReservation(new Product(productId, 10), orderId))
                .verifyComplete();

        verifyNoInteractions(productRepository);
        verify(reservationRepository, never()).save(any());
    }

    @Test
    void cancelReservation_isNoOp_whenReservationIsMissing() {
        UUID orderId = UUID.randomUUID();
        when(reservationRepository.findById(orderId)).thenReturn(Mono.empty());

        StepVerifier.create(productService.cancelReservation(new Product(UUID.randomUUID(), 10), orderId))
                .verifyComplete();

        verifyNoInteractions(productRepository);
        verify(reservationRepository, never()).save(any());
    }
}