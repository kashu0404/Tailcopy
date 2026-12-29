CREATE TABLE customers (
    id    INTEGER PRIMARY KEY,
    name  TEXT NOT NULL,
    email TEXT NOT NULL
);

CREATE TABLE orders (
    id          INTEGER PRIMARY KEY,
    customer_id INTEGER NOT NULL REFERENCES customers (id),
    amount      NUMERIC(10, 2) NOT NULL,
    status      TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- These rows exist before Debezium starts, so they arrive as the first full copy.
INSERT INTO customers VALUES (1, 'Amara', 'amara@example.com'), (2, 'Leo', 'leo@example.com');
INSERT INTO orders (id, customer_id, amount, status) VALUES (1, 1, 19.99, 'paid');
