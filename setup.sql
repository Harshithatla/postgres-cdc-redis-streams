-- Run as postgres superuser, then connect as cdc_user to cdc_source for the rest.

-- 1. Enable logical replication (requires restart)
ALTER SYSTEM SET wal_level = logical;
-- service postgresql restart

-- 2. Create role + database
CREATE USER cdc_user WITH PASSWORD 'cdc_pass' SUPERUSER;
CREATE DATABASE cdc_source OWNER cdc_user;

-- 3. Connect to cdc_source as cdc_user, then create source tables
CREATE TABLE customers (
    customer_id SERIAL PRIMARY KEY,
    full_name TEXT,
    email TEXT NOT NULL,
    first_name TEXT,
    last_name TEXT,
    created_at TIMESTAMP DEFAULT now()
);

CREATE TABLE orders (
    order_id SERIAL PRIMARY KEY,
    customer_id INT NOT NULL,
    order_total NUMERIC(10,2) NOT NULL,
    status TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT now()
);

CREATE TABLE payments (
    payment_id SERIAL PRIMARY KEY,
    order_id INT NOT NULL,
    amount NUMERIC(10,2) NOT NULL,
    payment_method TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT now()
);

CREATE TABLE shipments (
    shipment_id SERIAL PRIMARY KEY,
    order_id INT NOT NULL,
    carrier TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT now()
);

-- 4. Publication: the set of tables Debezium (or, here, our poller) subscribes to
CREATE PUBLICATION cdc_publication FOR TABLE customers, orders, payments, shipments;

-- 5. Logical replication slot using wal2json (same underlying mechanism Debezium uses)
SELECT pg_create_logical_replication_slot('cdc_slot', 'wal2json');

-- To reset between test runs:
-- TRUNCATE customers, orders, payments, shipments RESTART IDENTITY CASCADE;
-- SELECT pg_drop_replication_slot('cdc_slot');
-- SELECT pg_create_logical_replication_slot('cdc_slot', 'wal2json');
