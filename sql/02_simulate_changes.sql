-- 02_simulate_changes.sql
-- Run this against the source DB AFTER the pipeline is streaming to generate
-- a realistic mix of INSERT / UPDATE / DELETE events. Each statement becomes
-- one or more Debezium change events ('c', 'u', 'd') flowing through Kafka.

-- INSERT: a brand new customer (Debezium op = 'c')
INSERT INTO inventory.customers (customer_id, first_name, last_name, email, country, credit_limit)
VALUES (1006, 'Fatima', 'Al-Sayed', 'fatima.alsayed@example.com', 'Egypt', 31000.00);

-- UPDATE: credit limit increase (Debezium op = 'u')
-- This is the classic SCD2 case: the OLD row should be closed off and a NEW
-- versioned row opened in the dimension.
UPDATE inventory.customers SET credit_limit = 65000.00 WHERE customer_id = 1001;

-- UPDATE: customer relocates to a different country (another SCD2 version)
UPDATE inventory.customers SET country = 'Portugal' WHERE customer_id = 1002;

-- UPDATE: email correction
UPDATE inventory.customers SET email = 'chen.wei@newmail.com' WHERE customer_id = 1003;

-- DELETE: customer offboarded (Debezium op = 'd')
-- In SCD2 we don't physically delete — we close the current version and mark
-- it as deleted, preserving history.
DELETE FROM inventory.customers WHERE customer_id = 1005;

-- A second update to an already-updated row, to prove multiple versions chain
-- correctly (1001 should end up with 3 total versions: original, +credit, +credit again)
UPDATE inventory.customers SET credit_limit = 70000.00 WHERE customer_id = 1001;
