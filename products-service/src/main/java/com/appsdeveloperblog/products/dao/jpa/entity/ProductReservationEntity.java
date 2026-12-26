package com.appsdeveloperblog.products.dao.jpa.entity;

import org.springframework.data.annotation.Id;
import org.springframework.data.annotation.Version;
import org.springframework.data.relational.core.mapping.Column;
import org.springframework.data.relational.core.mapping.Table;

import java.util.UUID;

@Table("product_reservations")
public class ProductReservationEntity {
    @Id
    @Column("order_id")
    private UUID orderId;
    @Column("product_id")
    private UUID productId;
    @Column("quantity")
    private Integer quantity;
    @Column("status")
    private String status;
    @Version
    @Column("version")
    private Long version;

    public UUID getOrderId() {
        return orderId;
    }

    public void setOrderId(UUID orderId) {
        this.orderId = orderId;
    }

    public UUID getProductId() {
        return productId;
    }

    public void setProductId(UUID productId) {
        this.productId = productId;
    }

    public Integer getQuantity() {
        return quantity;
    }

    public void setQuantity(Integer quantity) {
        this.quantity = quantity;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }
}