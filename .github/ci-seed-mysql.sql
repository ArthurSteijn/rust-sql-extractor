-- Seed script for MySQL end-to-end integration tests.
DROP TABLE IF EXISTS orders;
DROP TABLE IF EXISTS product_notes;
DROP TABLE IF EXISTS empty_events;
DROP TABLE IF EXISTS customers;

CREATE TABLE customers (
    customer_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    first_name VARCHAR(50) NOT NULL,
    last_name TEXT NOT NULL,
    is_active BOOLEAN NOT NULL,
    credit_limit DECIMAL(18, 4),
    avatar_hash VARBINARY(32),
    metadata JSON,
    updated_at DATETIME(6) NOT NULL,
    INDEX idx_customers_updated_at (updated_at)
);

INSERT INTO customers (
    first_name,
    last_name,
    is_active,
    credit_limit,
    avatar_hash,
    metadata,
    updated_at
) VALUES
(
    'Ada',
    'Lovelace',
    TRUE,
    12500.5000,
    UNHEX('DEADBEEF'),
    JSON_OBJECT('tier', 'gold', 'verified', TRUE),
    '2026-01-10 10:00:00.123456'
),
(
    'Grace',
    'Hopper',
    TRUE,
    99999.1234,
    UNHEX('CAFEBABE'),
    JSON_OBJECT('tier', 'platinum'),
    '2026-01-11 12:30:00.654321'
);

CREATE TABLE orders (
    order_id INT AUTO_INCREMENT PRIMARY KEY,
    customer_id BIGINT NOT NULL,
    status ENUM('pending', 'paid', 'shipped') NOT NULL,
    total_due DECIMAL(18, 4) NOT NULL,
    order_date DATE NOT NULL,
    created_at DATETIME(3) NOT NULL,
    CONSTRAINT fk_orders_customer FOREIGN KEY (customer_id) REFERENCES customers(customer_id),
    INDEX idx_orders_cust_date (customer_id ASC, created_at DESC)
);

INSERT INTO orders (customer_id, status, total_due, order_date, created_at) VALUES
(1, 'paid', 250.7500, '2026-02-01', '2026-02-01 09:15:30.125'),
(2, 'shipped', 1024.0000, '2026-02-02', '2026-02-02 14:45:00.000');

CREATE TABLE product_notes (
    note_id INT PRIMARY KEY,
    title VARCHAR(200) NOT NULL,
    body TEXT
);

INSERT INTO product_notes (note_id, title, body) VALUES
(1, 'Widget A', 'Initial note for A'),
(2, 'Widget B', 'Initial note for B');

CREATE TABLE empty_events (
    event_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    payload BLOB,
    amount DECIMAL(10, 2),
    is_processed BOOLEAN,
    created_at DATETIME(6)
);

ANALYZE TABLE customers, orders, product_notes, empty_events;
