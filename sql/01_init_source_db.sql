-- 01_init_source_db.sql
-- Source OLTP database schema. This is the "production ERP-style" database
-- that Debezium captures changes from. We model a `customers` master-data
-- table because slowly-changing customer/vendor master data is exactly the
-- kind of table that downstream warehouses track with SCD Type 2 history.
--
-- The key requirement for log-based CDC on Postgres is logical replication:
--   - wal_level = logical          (set via docker command flags, see compose file)
--   - REPLICA IDENTITY FULL        (so UPDATE/DELETE events carry the BEFORE image)

CREATE SCHEMA IF NOT EXISTS inventory;

CREATE TABLE inventory.customers (
    customer_id     INTEGER PRIMARY KEY,
    first_name      VARCHAR(100)    NOT NULL,
    last_name       VARCHAR(100)    NOT NULL,
    email           VARCHAR(255)    NOT NULL,
    country         VARCHAR(100)    NOT NULL,
    credit_limit    NUMERIC(12,2)   NOT NULL DEFAULT 0,
    updated_at      TIMESTAMP       NOT NULL DEFAULT now()
);

-- REPLICA IDENTITY FULL ensures DELETE and UPDATE events include the full
-- previous row state, not just the primary key. Without this, the CDC stream
-- can't tell you what a column's value was before it changed.
ALTER TABLE inventory.customers REPLICA IDENTITY FULL;

-- Seed initial data (these arrive as Debezium "snapshot" / read events 'r')
INSERT INTO inventory.customers (customer_id, first_name, last_name, email, country, credit_limit) VALUES
    (1001, 'Aarav',   'Sharma',   'aarav.sharma@example.com',   'India',          50000.00),
    (1002, 'Beatriz', 'Costa',    'beatriz.costa@example.com',  'Brazil',         35000.00),
    (1003, 'Chen',    'Wei',      'chen.wei@example.com',       'China',          80000.00),
    (1004, 'Diana',   'Mueller',  'diana.mueller@example.com',  'Germany',        42000.00),
    (1005, 'Emeka',   'Okafor',   'emeka.okafor@example.com',   'Nigeria',        28000.00);

-- A trigger to keep updated_at current on any UPDATE — gives us a natural
-- "source change timestamp" to carry through the pipeline.
CREATE OR REPLACE FUNCTION inventory.set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_customers_updated_at
    BEFORE UPDATE ON inventory.customers
    FOR EACH ROW
    EXECUTE FUNCTION inventory.set_updated_at();
