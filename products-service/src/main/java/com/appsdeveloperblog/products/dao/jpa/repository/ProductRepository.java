package com.appsdeveloperblog.products.dao.jpa.repository;

import com.appsdeveloperblog.products.dao.jpa.entity.ProductEntity;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import org.springframework.stereotype.Repository;

import java.util.UUID;

@Repository
public interface ProductRepository extends ReactiveCrudRepository<ProductEntity, UUID> {
}
