CREATE SCHEMA IF NOT EXISTS source;
CREATE SCHEMA IF NOT EXISTS warehouse;

CREATE TABLE IF NOT EXISTS source.customers (
    customer_id BIGSERIAL PRIMARY KEY,
    registration_date DATE NOT NULL,
    country VARCHAR(2) NOT NULL,
    age SMALLINT NOT NULL CHECK (age BETWEEN 18 AND 90),
    gender VARCHAR(16) NOT NULL,
    acquisition_channel VARCHAR(32) NOT NULL,
    is_premium BOOLEAN NOT NULL DEFAULT FALSE,
    churn_propensity NUMERIC(5, 4) NOT NULL CHECK (churn_propensity BETWEEN 0 AND 1),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS source.products (
    product_id BIGSERIAL PRIMARY KEY,
    category VARCHAR(64) NOT NULL,
    price NUMERIC(12, 2) NOT NULL CHECK (price > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS source.orders (
    order_id UUID PRIMARY KEY,
    customer_id BIGINT NOT NULL REFERENCES source.customers(customer_id),
    order_time TIMESTAMPTZ NOT NULL,
    status VARCHAR(16) NOT NULL CHECK (status IN ('completed', 'cancelled', 'refunded')),
    total_amount NUMERIC(12, 2) NOT NULL CHECK (total_amount >= 0)
);

CREATE TABLE IF NOT EXISTS source.order_items (
    order_id UUID NOT NULL REFERENCES source.orders(order_id),
    product_id BIGINT NOT NULL REFERENCES source.products(product_id),
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(12, 2) NOT NULL CHECK (unit_price > 0),
    PRIMARY KEY (order_id, product_id)
);

CREATE TABLE IF NOT EXISTS source.customer_events (
    event_id UUID PRIMARY KEY,
    customer_id BIGINT NOT NULL REFERENCES source.customers(customer_id),
    event_type VARCHAR(32) NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    product_id BIGINT REFERENCES source.products(product_id),
    session_id UUID NOT NULL,
    device VARCHAR(16) NOT NULL
);

CREATE TABLE IF NOT EXISTS source.generator_batches (
    batch_id UUID PRIMARY KEY,
    mode VARCHAR(16) NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL,
    customers_created INTEGER NOT NULL DEFAULT 0,
    orders_created INTEGER NOT NULL DEFAULT 0,
    events_created INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_events_customer_time
    ON source.customer_events (customer_id, event_time);
CREATE INDEX IF NOT EXISTS idx_events_time
    ON source.customer_events (event_time);
CREATE INDEX IF NOT EXISTS idx_orders_customer_time
    ON source.orders (customer_id, order_time);
CREATE INDEX IF NOT EXISTS idx_orders_time
    ON source.orders (order_time);
