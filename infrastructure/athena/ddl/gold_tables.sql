-- Run in Athena after Glue loads gold Parquet (adjust database/bucket).

CREATE DATABASE IF NOT EXISTS retail_gold;

-- Example external table (replace BUCKET)
CREATE EXTERNAL TABLE IF NOT EXISTS retail_gold.fact_sales (
    order_line_id string,
    order_id string,
    customer_id string,
    product_id string,
    quantity int,
    unit_price double,
    line_amount double
)
PARTITIONED BY (order_date date)
STORED AS PARQUET
LOCATION 's3://sidequest-retail-dwh-877189565402-apse2/gold/fact_sales/';

CREATE EXTERNAL TABLE IF NOT EXISTS retail_gold.dim_product (
    id bigint,
    title string,
    price double,
    category string,
    description string,
    valid_from timestamp,
    valid_to timestamp,
    is_current boolean,
    record_src string,
    product_sk string
)
STORED AS PARQUET
LOCATION 's3://sidequest-retail-dwh-877189565402-apse2/gold/dim_product/';

CREATE EXTERNAL TABLE IF NOT EXISTS retail_gold.dim_customer (
    customer_id string,
    email string,
    segment string,
    country string,
    created_at string,
    updated_at string,
    valid_from timestamp,
    valid_to timestamp,
    is_current boolean,
    record_src string,
    customer_sk string
)
STORED AS PARQUET
LOCATION 's3://sidequest-retail-dwh-877189565402-apse2/gold/dim_customer/';

-- Revenue by product
-- SELECT product_id, SUM(line_amount) FROM retail_gold.fact_sales GROUP BY 1;

-- Clickstream funnel
-- SELECT event_type, COUNT(*) FROM retail_gold.fact_clickstream GROUP BY 1;