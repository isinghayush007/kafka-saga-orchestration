CREATE TABLE IF NOT EXISTS orders (
    id UUID PRIMARY KEY,
    status VARCHAR(50),
    customer_id UUID,
    product_id UUID,
    product_quantity INTEGER,
    version BIGINT
);

CREATE TABLE IF NOT EXISTS orders_history (
    id UUID PRIMARY KEY,
    order_id UUID,
    status VARCHAR(50),
    created_at TIMESTAMP,
    version BIGINT,
    CONSTRAINT uk_orders_history_order_status UNIQUE (order_id, status)
);
