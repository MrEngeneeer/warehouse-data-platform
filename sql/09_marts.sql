/* Создание витрин для ClickHouse */

-- Движение по складам.
-- Вспомогательное представление. Оно выдаёт две записи только там, где операция затрагивает два склада. Ключ 0 означает, что роль склада не применяется.
CREATE DATABASE IF NOT EXISTS mart;

CREATE OR REPLACE VIEW mart.stock_entry AS
SELECT toDate(occurred_at, 'UTC') AS day, to_warehouse_key AS warehouse_key,
       product_key, movement_id, movement_type, quantity, unit_price, toInt8(1) AS direction
FROM dwh.v_movement WHERE to_warehouse_key != 0
UNION ALL
SELECT toDate(occurred_at, 'UTC') AS day, from_warehouse_key AS warehouse_key,
       product_key, movement_id, movement_type, quantity, unit_price, toInt8(-1) AS direction
FROM dwh.v_movement WHERE from_warehouse_key != 0;

-- Витрина оборотов.
CREATE OR REPLACE VIEW mart.turnover_daily AS
SELECT day, warehouse_key, product_key,
       sumIf(quantity, movement_type = 'receipt') AS receipt_qty,
       sumIf(quantity, movement_type = 'shipment') AS shipment_qty,
       sumIf(quantity, movement_type = 'transfer' AND direction = 1) AS transfer_in_qty,
       sumIf(quantity, movement_type = 'transfer' AND direction = -1) AS transfer_out_qty,
       sum(toInt64(quantity) * direction) AS net_qty,
       sumIf(toDecimal128(ifNull(unit_price, 0), 2) * toInt64(quantity),
             movement_type IN ('receipt','shipment')) AS external_amount,
       toFloat64(external_amount) / nullIf(receipt_qty + shipment_qty, 0) AS avg_unit_price,
       count() AS warehouse_operations
FROM mart.stock_entry
GROUP BY day, warehouse_key, product_key;

-- Витрина ежедневных остатков.
CREATE OR REPLACE VIEW mart.balance_daily AS
WITH
    (SELECT max(day) FROM mart.turnover_daily) AS last_day,
    pairs AS (
        SELECT warehouse_key, product_key, min(day) AS first_day
        FROM mart.turnover_daily GROUP BY warehouse_key, product_key
    ),
    calendar AS (
        SELECT warehouse_key, product_key,
               addDays(first_day, toInt32(offset_day)) AS day
        FROM pairs
        ARRAY JOIN range(toUInt32(dateDiff('day', first_day, last_day) + 1)) AS offset_day
    ),
    dense AS (
        SELECT c.day AS day, c.warehouse_key AS warehouse_key, c.product_key AS product_key,
               ifNull(t.net_qty, 0) AS daily_change,
               ifNull(t.shipment_qty, 0) AS shipped
        FROM calendar AS c LEFT JOIN mart.turnover_daily AS t
          ON t.day = c.day AND t.warehouse_key = c.warehouse_key
                       AND t.product_key = c.product_key
    )
SELECT day, warehouse_key, product_key, daily_change, shipped,
       sum(daily_change) OVER (
           PARTITION BY warehouse_key, product_key ORDER BY day
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS closing_qty,
       closing_qty - daily_change AS opening_qty
FROM dense;

