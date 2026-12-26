CREATE TABLE IF NOT EXISTS payments (
    id UUID PRIMARY KEY,
    order_id UUID UNIQUE,
    product_id UUID,
    product_price NUMERIC(38, 2),
    product_quantity INTEGER,
    version BIGINT NOT NULL
);