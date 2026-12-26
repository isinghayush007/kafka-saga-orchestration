CREATE TABLE IF NOT EXISTS products (
    id UUID PRIMARY KEY,
    quantity INTEGER,
    name VARCHAR(255),
    price NUMERIC(38, 2),
    version BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS product_reservations (
    order_id UUID PRIMARY KEY,
    product_id UUID NOT NULL,
    quantity INTEGER NOT NULL,
    status VARCHAR(20) NOT NULL,
    version BIGINT NOT NULL
);
