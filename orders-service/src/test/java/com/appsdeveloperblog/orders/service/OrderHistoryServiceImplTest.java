package com.appsdeveloperblog.orders.service;

import com.appsdeveloperblog.core.types.OrderStatus;
import com.appsdeveloperblog.orders.dao.jpa.entity.OrderHistoryEntity;
import com.appsdeveloperblog.orders.dao.jpa.repository.OrderHistoryRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderHistoryServiceImplTest {

    @Mock
    private OrderHistoryRepository orderHistoryRepository;

    private OrderHistoryServiceImpl orderHistoryService;

    @BeforeEach
    void setUp() {
        orderHistoryService = new OrderHistoryServiceImpl(orderHistoryRepository);
    }

    @Test
    void add_isNoOpWhenStatusAlreadyExists() {
        UUID orderId = UUID.randomUUID();
        when(orderHistoryRepository.existsByOrderIdAndStatus(orderId, OrderStatus.CREATED))
                .thenReturn(Mono.just(true));

        StepVerifier.create(orderHistoryService.add(orderId, OrderStatus.CREATED))
                .verifyComplete();

        verify(orderHistoryRepository, never()).save(any());
    }

    @Test
    void add_savesHistoryWhenStatusDoesNotExist() {
        UUID orderId = UUID.randomUUID();
        when(orderHistoryRepository.existsByOrderIdAndStatus(orderId, OrderStatus.APPROVED))
                .thenReturn(Mono.just(false));
        when(orderHistoryRepository.save(any(OrderHistoryEntity.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));

        StepVerifier.create(orderHistoryService.add(orderId, OrderStatus.APPROVED))
                .verifyComplete();

        ArgumentCaptor<OrderHistoryEntity> captor = ArgumentCaptor.forClass(OrderHistoryEntity.class);
        verify(orderHistoryRepository).save(captor.capture());
        OrderHistoryEntity saved = captor.getValue();
        assertThat(saved.getOrderId()).isEqualTo(orderId);
        assertThat(saved.getStatus()).isEqualTo(OrderStatus.APPROVED);
        assertThat(saved.getId()).isNotNull();
        assertThat(saved.getCreatedAt()).isNotNull();
    }
}