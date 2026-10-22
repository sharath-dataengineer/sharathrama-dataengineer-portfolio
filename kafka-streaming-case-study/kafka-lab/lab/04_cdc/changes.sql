-- Lab 04 — Changes: run via 'make lab-04-seed' to fire CDC events.
-- Each statement below produces an event in the Debezium Kafka topic.
-- Run 'make lab-04-consume' in another terminal first so you can watch them arrive.

-- UPDATE: ship an order (op=u)
UPDATE orders SET status = 'shipped', updated_at = NOW() WHERE id = 3;

-- UPDATE: complete another order (op=u)
UPDATE orders SET status = 'completed', updated_at = NOW() WHERE id = 4;

-- INSERT: new enterprise customer (op=c)
INSERT INTO customers (name, email, tier)
VALUES ('Delta Co', 'billing@delta.com', 'enterprise');

-- INSERT: new order for Delta Co (op=c)
INSERT INTO orders (customer_id, product, amount, status)
SELECT id, 'TT-PREMIUM', 799.99, 'pending'
  FROM customers WHERE email = 'billing@delta.com';

-- UPDATE: upgrade Beta LLC to enterprise (op=u)
UPDATE customers SET tier = 'enterprise' WHERE email = 'admin@beta.com';

-- DELETE: cancel an order (op=d)
-- Debezium emits a tombstone (null value) after the delete event — standard Kafka compaction signal
DELETE FROM orders WHERE id = 2;
