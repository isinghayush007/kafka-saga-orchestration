CREATE TABLE IF NOT EXISTS products (
    id UUID PRIMARY KEY,
    quantity INTEGER,
    name VARCHAR(255),
    price NUMERIC(38, 2),
    version BIGINT NOT NULL
);
