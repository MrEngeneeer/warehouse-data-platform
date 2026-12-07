/* Аналитические запросы */

-- 1. Какие товары лидируют по числу движений?
WITH t AS (
    SELECT product_key, count() AS n FROM dwh.v_movement GROUP BY product_key
)
SELECT product_key, n, dense_rank() OVER (ORDER BY n DESC) AS place
FROM t ORDER BY n DESC, product_key LIMIT 10;

-- 2. Какие товары имеют минимальный оборот?
WITH products AS (
    SELECT product_key, argMax(sku, valid_from_batch) AS sku
    FROM dwh.dim_product GROUP BY product_key
), amounts AS (
    SELECT product_key, sum(external_amount) AS amt
    FROM mart.turnover_daily GROUP BY product_key
)
SELECT p.sku, ifNull(a.amt, 0) AS turnover
FROM products p LEFT JOIN amounts a ON p.product_key = a.product_key
ORDER BY turnover, p.sku LIMIT 10;

-- 3. Поступления и отгрузки по месяцам
SELECT toStartOfMonth(day) AS month_start, sum(receipt_qty) AS receipts,
       sum(shipment_qty) AS shipments
FROM mart.turnover_daily GROUP BY month_start ORDER BY month_start;

-- 4. В какие месяцы обычно выше отгрузки?
WITH monthly AS (
    SELECT toStartOfMonth(day) AS m, sum(shipment_qty) AS shipped
    FROM mart.turnover_daily
    WHERE day >= '2024-01-01' AND day < '2026-01-01'
    GROUP BY m
)
SELECT toMonth(m) AS month_no, count() AS years_observed,
       avg(shipped) AS mean_monthly_units
FROM monthly GROUP BY month_no ORDER BY month_no;

-- 5. Сколько штук приходится в среднем на одно движение каждого типа?
SELECT movement_type, count() AS operations, avg(quantity) AS units_per_operation
FROM dwh.v_movement GROUP BY movement_type ORDER BY movement_type;

-- 6. Как менялась средняя цена товара?
WITH monthly AS (
    SELECT product_key, toStartOfMonth(occurred_at) AS m,
           toFloat64(sum(quantity * unit_price)) / sum(quantity) AS price
    FROM dwh.v_movement WHERE movement_type = 'receipt'
    GROUP BY product_key, m
), history AS (
    SELECT product_key, m, price,
           lagInFrame(toNullable(price), 1, NULL) OVER (
               PARTITION BY product_key ORDER BY m
               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
           ) AS prev_price
    FROM monthly
)
SELECT product_key, m, price, prev_price, price - prev_price AS price_change
FROM history ORDER BY product_key, m;

-- 7. Какие поставщики привезли больше всего товара?
WITH supplies AS (
    SELECT supplier_key, uniqExact(doc_no) AS deliveries, sum(quantity) AS units,
           sum(quantity * unit_price) AS purchase_amount
    FROM dwh.v_movement WHERE movement_type = 'receipt' GROUP BY supplier_key
), names AS (
    SELECT supplier_key, name FROM dwh.dim_supplier FINAL
)
SELECT s.supplier_key, n.name, s.deliveries, s.units, s.purchase_amount
FROM supplies s LEFT JOIN names n ON s.supplier_key = n.supplier_key
ORDER BY s.units DESC, s.supplier_key;

-- 8. Каков был остаток на выбранную дату?
WITH (SELECT max(toDate(occurred_at, 'UTC')) FROM dwh.v_movement) AS last_day
SELECT day, warehouse_key, sum(closing_qty) AS stock_units
FROM mart.balance_daily
WHERE day IN (toDate('2025-06-30'), last_day)
GROUP BY day, warehouse_key ORDER BY day, warehouse_key;

-- 9. Для каких позиций осталось менее трёх дней запаса?
WITH daily AS (
    SELECT day, warehouse_key, product_key, closing_qty,
           avg(shipped) OVER w AS avg_shipped_7d,
           count() OVER w AS days_observed
    FROM mart.balance_daily
    WINDOW w AS (PARTITION BY warehouse_key, product_key ORDER BY day
                 ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)
), (SELECT max(toDate(occurred_at, 'UTC')) FROM dwh.v_movement) AS last_day
SELECT warehouse_key, product_key, closing_qty, avg_shipped_7d,
       closing_qty / nullIf(avg_shipped_7d, 0) AS days_left
FROM daily
WHERE day = last_day AND days_observed = 7 AND avg_shipped_7d > 0
  AND closing_qty < 3 * avg_shipped_7d
ORDER BY days_left, warehouse_key, product_key;

-- 10. На сколько изменился оборот относительно предыдущего периода?
SELECT warehouse_key,
       sumIf(external_amount, day >= '2025-10-01' AND day < '2025-11-01') AS october,
       sumIf(external_amount, day >= '2025-11-01' AND day < '2025-12-01') AS november,
       november - october AS change_amount,
       100.0 * toFloat64(november - october) / nullIf(toFloat64(october), 0) AS change_pct
FROM mart.turnover_daily
WHERE day >= '2025-10-01' AND day < '2025-12-01'
GROUP BY warehouse_key ORDER BY warehouse_key;
