CREATE TABLE customers (
    id integer PRIMARY KEY,
    segment integer NOT NULL
);
INSERT INTO customers
SELECT id, CASE WHEN id IN (41, 42) THEN 1 ELSE 0 END
FROM generate_series(1, 4096) AS series(id);
CREATE INDEX customers_segment_idx ON customers (segment);

CREATE TABLE orders (
    id integer PRIMARY KEY,
    customer_id integer NOT NULL REFERENCES customers,
    region integer NOT NULL,
    amount integer
) WITH (parallel_workers = 2);
INSERT INTO orders
SELECT id, 1 + id % 4096, id % 16,
       CASE WHEN id % 19 <> 0 THEN id % 201 END
FROM generate_series(1, 240000) AS series(id);
CREATE INDEX orders_customer_idx ON orders (customer_id);

-- A target of 1000 covers every row, so each run sees the same stats.
SET default_statistics_target = 1000;
ANALYZE customers;
ANALYZE orders;
