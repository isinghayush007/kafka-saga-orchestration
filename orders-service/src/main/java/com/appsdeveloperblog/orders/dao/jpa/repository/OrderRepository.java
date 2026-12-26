package com.appsdeveloperblog.orders.dao.jpa.repository;

import com.appsdeveloperblog.orders.dao.jpa.entity.OrderEntity;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import org.springframework.stereotype.Repository;

import java.util.UUID;

@Repository
public interface OrderRepository extends ReactiveCrudRepository<OrderEntity, UUID> {
}