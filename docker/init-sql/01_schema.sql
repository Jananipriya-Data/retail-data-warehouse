CREATE TABLE customers (
    customer_id   VARCHAR(32) PRIMARY KEY,
    email         VARCHAR(255) NOT NULL,
    segment       VARCHAR(64)  NOT NULL,
    country       VARCHAR(2)   NOT NULL,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE orders (
    order_id      VARCHAR(32) PRIMARY KEY,
    customer_id   VARCHAR(32) NOT NULL REFERENCES customers(customer_id),
    order_date    DATE NOT NULL,
    status        VARCHAR(32) NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE order_lines (
    order_line_id VARCHAR(32) PRIMARY KEY,
    order_id      VARCHAR(32) NOT NULL REFERENCES orders(order_id),
    customer_id   VARCHAR(32) NOT NULL,
    order_date    DATE NOT NULL,
    product_id    VARCHAR(32) NOT NULL,
    quantity      INT NOT NULL CHECK (quantity > 0),
    unit_price    NUMERIC(12, 2) NOT NULL,
    line_amount   NUMERIC(12, 2) NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE payments (
    payment_id    VARCHAR(32) PRIMARY KEY,
    order_id      VARCHAR(32) NOT NULL REFERENCES orders(order_id),
    amount        NUMERIC(12, 2) NOT NULL,
    status        VARCHAR(32) NOT NULL,
    paid_at       TIMESTAMPTZ NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE cdc_outbox (
    id            BIGSERIAL PRIMARY KEY,
    entity        VARCHAR(64) NOT NULL,
    op            CHAR(1) NOT NULL CHECK (op IN ('I', 'U', 'D')),
    pk            JSONB NOT NULL,
    before_row    JSONB,
    after_row     JSONB,
    event_ts      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    exported      BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX idx_cdc_outbox_entity_exported ON cdc_outbox (entity, exported, id);

CREATE OR REPLACE FUNCTION cdc_capture() RETURNS TRIGGER AS $$
DECLARE
    pk_json JSONB;
    ent TEXT := TG_TABLE_NAME;
BEGIN
    IF TG_OP = 'DELETE' THEN
        pk_json := jsonb_build_object(TG_ARGV[0], (to_jsonb(OLD) ->> TG_ARGV[0]));
        INSERT INTO cdc_outbox (entity, op, pk, before_row, after_row)
        VALUES (ent, 'D', pk_json, to_jsonb(OLD), NULL);
        RETURN OLD;
    ELSIF TG_OP = 'UPDATE' THEN
        pk_json := jsonb_build_object(TG_ARGV[0], (to_jsonb(NEW) ->> TG_ARGV[0]));
        INSERT INTO cdc_outbox (entity, op, pk, before_row, after_row)
        VALUES (ent, 'U', pk_json, to_jsonb(OLD), to_jsonb(NEW));
        NEW.updated_at := NOW();
        RETURN NEW;
    ELSE
        pk_json := jsonb_build_object(TG_ARGV[0], (to_jsonb(NEW) ->> TG_ARGV[0]));
        INSERT INTO cdc_outbox (entity, op, pk, before_row, after_row)
        VALUES (ent, 'I', pk_json, NULL, to_jsonb(NEW));
        RETURN NEW;
    END IF;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_customers_cdc
AFTER INSERT OR UPDATE OR DELETE ON customers
FOR EACH ROW EXECUTE FUNCTION cdc_capture('customer_id');

CREATE TRIGGER trg_order_lines_cdc
AFTER INSERT OR UPDATE OR DELETE ON order_lines
FOR EACH ROW EXECUTE FUNCTION cdc_capture('order_line_id');

CREATE TRIGGER trg_payments_cdc
AFTER INSERT OR UPDATE OR DELETE ON payments
FOR EACH ROW EXECUTE FUNCTION cdc_capture('payment_id');