package com.appsdeveloperblog.products.dao.jpa.repository;

import com.appsdeveloperblog.products.dao.jpa.entity.ProductReservationEntity;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import org.springframework.stereotype.Repository;

import java.util.UUID;

@Repository
public interface ProductReservationRepository extends ReactiveCrudRepository<ProductReservationEntity, UUID> {
}