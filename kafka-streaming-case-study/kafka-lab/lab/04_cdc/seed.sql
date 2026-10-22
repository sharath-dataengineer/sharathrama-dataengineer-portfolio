-- Lab 04 — Seed: run automatically by Postgres on first startup.
-- Creates tables + Debezium replication user + initial data.

-- Debezium needs a dedicated user with REPLICATION privilege.
-- It reads the Write-Ahead Log (WAL), not the tables directly.
CREATE USER debezium WITH REPLICATION LOGIN PASSWORD 'debezium';
GRANT USAGE  ON SCHEMA public TO debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium;

-- ── Tables ──────────────────────────────────────────────────────────────────

CREATE TABLE customers (
    id         SERIAL PRIMARY KEY,
    name       VARCHAR(100) NOT NULL,
    email      VARCHAR(200) UNIQUE NOT NULL,
    tier       VARCHAR(20)  NOT NULL DEFAULT 'basic',
    created_at TIMESTAMP    NOT NULL DEFAULT NOW()
);

CREATE TABLE orders (
    id          SERIAL PRIMARY KEY,
    customer_id INTEGER      NOT NULL REFERENCES customers(id),
    product     VARCHAR(20)  NOT NULL,
    amount      NUMERIC(10,2) NOT NULL,
    status      VARCHAR(20)  NOT NULL DEFAULT 'pending',
    created_at  TIMESTAMP    NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMP    NOT NULL DEFAULT NOW()
);

-- ── Seed data ────────────────────────────────────────────────────────────────
-- These rows trigger Debezium "read" (snapshot) events when the connector
-- first starts and takes an initial snapshot.

INSERT INTO customers (name, email, tier) VALUES
    ('Acme Corp',  'billing@acme.com',  'enterprise'),
    ('Beta LLC',   'admin@beta.com',    'pro'),
    ('Gamma Inc',  'ops@gamma.com',     'basic');

INSERT INTO orders (customer_id, product, amount, status) VALUES
    (1, 'TT-PREMIUM',  499.99, 'completed'),
    (1, 'QB-PLUS',     299.99, 'completed'),
    (2, 'TT-BASIC',     89.99, 'pending'),
    (3, 'PAYROLL',     199.99, 'processing');
