-- 300 customers
INSERT INTO customers (customer_id, email, segment, country, created_at, updated_at)
SELECT
    'C' || LPAD(i::text, 6, '0'),
    'user' || i || '@example.com',
    (ARRAY['retail', 'wholesale', 'vip'])[1 + (i % 3)],
    (ARRAY['AU', 'NZ', 'SG', 'US', 'GB'])[1 + (i % 5)],
  TIMESTAMP '2024-01-01' + (i || ' days')::interval,
  TIMESTAMP '2024-01-01' + (i || ' days')::interval
FROM generate_series(1, 300) AS i;

-- 800 orders (one order per row for simplicity; some customers repeat)
INSERT INTO orders (order_id, customer_id, order_date, status, created_at, updated_at)
SELECT
    'O' || LPAD(i::text, 6, '0'),
    'C' || LPAD((((i * 7) % 300) + 1)::text, 6, '0'),
    DATE '2024-06-01' + (i % 120),
    (ARRAY['placed', 'shipped', 'completed', 'cancelled'])[1 + (i % 4)],
  NOW() - (i || ' hours')::interval,
  NOW() - (i || ' hours')::interval
FROM generate_series(1, 800) AS i;

-- 800 order lines (1:1 with orders)
INSERT INTO order_lines (order_line_id, order_id, customer_id, order_date, product_id, quantity, unit_price, line_amount, updated_at)
SELECT
    'OL' || LPAD(i::text, 6, '0'),
    'O' || LPAD(i::text, 6, '0'),
    'C' || LPAD((((i * 7) % 300) + 1)::text, 6, '0'),
    DATE '2024-06-01' + (i % 120),
    ((i % 100) + 1)::text,
    1 + (i % 5),
    ROUND((10 + (i % 90))::numeric, 2),
    ROUND((1 + (i % 5)) * (10 + (i % 90))::numeric, 2),
    NOW() - (i || ' hours')::interval
FROM generate_series(1, 800) AS i;

-- 800 payments
INSERT INTO payments (payment_id, order_id, amount, status, paid_at, updated_at)
SELECT
    'P' || LPAD(i::text, 6, '0'),
    'O' || LPAD(i::text, 6, '0'),
    ROUND((1 + (i % 5)) * (10 + (i % 90))::numeric, 2),
    (ARRAY['captured', 'refunded', 'failed'])[1 + (i % 3)],
    TIMESTAMP '2024-06-01' + (i || ' hours')::interval,
    NOW() - (i || ' minutes')::interval
FROM generate_series(1, 800) AS i;

-- Bootstrap CDC outbox from existing rows (initial load)
INSERT INTO cdc_outbox (entity, op, pk, before_row, after_row, event_ts, exported)
SELECT 'customers', 'I', jsonb_build_object('customer_id', customer_id), NULL, to_jsonb(c), created_at, FALSE
FROM customers c;

INSERT INTO cdc_outbox (entity, op, pk, before_row, after_row, event_ts, exported)
SELECT 'order_lines', 'I', jsonb_build_object('order_line_id', order_line_id), NULL, to_jsonb(ol), updated_at, FALSE
FROM order_lines ol;

INSERT INTO cdc_outbox (entity, op, pk, before_row, after_row, event_ts, exported)
SELECT 'payments', 'I', jsonb_build_object('payment_id', payment_id), NULL, to_jsonb(p), paid_at, FALSE
FROM payments p;