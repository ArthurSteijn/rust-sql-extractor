-- Seed script for PostgreSQL end-to-end integration tests.
DROP SCHEMA IF EXISTS sales CASCADE;
CREATE SCHEMA sales;

CREATE TYPE sales.order_status AS ENUM ('pending', 'paid', 'shipped');

CREATE TABLE sales.customers (
    customer_id BIGSERIAL PRIMARY KEY,
    first_name VARCHAR(50) NOT NULL,
    last_name TEXT NOT NULL,
    is_active BOOLEAN NOT NULL,
    credit_limit NUMERIC(18, 4),
    avatar_hash BYTEA,
    external_id UUID NOT NULL,
    metadata JSONB,
    tags TEXT[],
    scores INTEGER[],
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_customers_updated_at ON sales.customers (updated_at);

INSERT INTO sales.customers (
    first_name,
    last_name,
    is_active,
    credit_limit,
    avatar_hash,
    external_id,
    metadata,
    tags,
    scores,
    updated_at
) VALUES
(
    'Ada',
    'Lovelace',
    TRUE,
    12500.5000,
    E'\\xDEADBEEF',
    '11111111-1111-4111-8111-111111111111',
    '{"tier":"gold","verified":true}',
    ARRAY['vip', 'math'],
    ARRAY[10, 20, 30],
    TIMESTAMPTZ '2026-01-10 10:00:00.123456+00:00'
),
(
    'Grace',
    'Hopper',
    TRUE,
    99999.1234,
    E'\\xCAFEBABE',
    '22222222-2222-4222-8222-222222222222',
    '{"tier":"platinum"}',
    ARRAY['compiler'],
    ARRAY[40, 50],
    TIMESTAMPTZ '2026-01-11 12:30:00.654321+00:00'
);

CREATE TABLE sales.orders (
    order_id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id BIGINT NOT NULL REFERENCES sales.customers(customer_id),
    status sales.order_status NOT NULL,
    total_due NUMERIC(18, 4) NOT NULL,
    order_date DATE NOT NULL,
    created_at TIMESTAMP WITHOUT TIME ZONE NOT NULL
);

CREATE INDEX idx_orders_cust_date ON sales.orders (customer_id ASC, created_at DESC);

INSERT INTO sales.orders (customer_id, status, total_due, order_date, created_at) VALUES
(1, 'paid', 250.7500, DATE '2026-02-01', TIMESTAMP '2026-02-01 09:15:30.125'),
(2, 'shipped', 1024.0000, DATE '2026-02-02', TIMESTAMP '2026-02-02 14:45:00');

CREATE TABLE sales.product_notes (
    note_id INT PRIMARY KEY,
    title TEXT NOT NULL,
    body TEXT
);

INSERT INTO sales.product_notes (note_id, title, body) VALUES
(1, 'Widget A', 'Initial note for A'),
(2, 'Widget B', 'Initial note for B');

CREATE TABLE sales.empty_events (
    event_id BIGSERIAL PRIMARY KEY,
    payload BYTEA,
    amount NUMERIC(10, 2),
    is_processed BOOLEAN,
    created_at TIMESTAMPTZ
);

ANALYZE sales.customers;
ANALYZE sales.orders;
ANALYZE sales.product_notes;
ANALYZE sales.empty_events;
