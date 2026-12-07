/* Инициализация DWH в ClickHouse*/

CREATE DATABASE IF NOT EXISTS dwh;

CREATE TABLE IF NOT EXISTS dwh.dim_product (
    product_key UInt64,
    valid_from_batch UInt64,
    sku String,
    product_name String,
    category_code LowCardinality(String),
    category_name LowCardinality(String)
) ENGINE = ReplacingMergeTree
ORDER BY (product_key, valid_from_batch);

CREATE TABLE IF NOT EXISTS dwh.dim_supplier (
    supplier_key UInt64, code String, name String, load_version UInt64
) ENGINE = ReplacingMergeTree(load_version)
ORDER BY supplier_key;

CREATE TABLE IF NOT EXISTS dwh.dim_warehouse (
    warehouse_key UInt64, code String, name String, load_version UInt64
) ENGINE = ReplacingMergeTree(load_version)
ORDER BY warehouse_key;

CREATE TABLE IF NOT EXISTS dwh.fact_movement (
    movement_id UInt64,
    occurred_at DateTime64(6, 'UTC'),
    movement_date Date MATERIALIZED toDate(occurred_at),
    doc_no String,
    movement_type LowCardinality(String),
    product_key UInt64,
    product_version UInt64,
    supplier_key UInt64,
    from_warehouse_key UInt64,
    to_warehouse_key UInt64,
    quantity UInt32,
    unit_price Nullable(Decimal(14, 2)),
    load_version UInt64
) ENGINE = ReplacingMergeTree(load_version)
ORDER BY movement_id;

CREATE VIEW IF NOT EXISTS dwh.v_movement AS
SELECT * FROM dwh.fact_movement FINAL;
