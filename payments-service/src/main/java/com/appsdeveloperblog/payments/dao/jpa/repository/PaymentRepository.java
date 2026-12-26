package com.appsdeveloperblog.payments.dao.jpa.repository;

import com.appsdeveloperblog.payments.dao.jpa.entity.PaymentEntity;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Repository
public interface PaymentRepository extends ReactiveCrudRepository<PaymentEntity, UUID> {
    Mono<PaymentEntity> findByOrderId(UUID orderId);
}
