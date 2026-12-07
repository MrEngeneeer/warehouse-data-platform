/* Проверка генератора */

-- 1. Сколько движений создалось и за какой период.
SELECT count(*) AS movements, min(occurred_at) AS first_at, max(occurred_at) AS last_at
FROM stock_movements;

-- 2. Какие операции представлены и сколько создано товаров.
SELECT doc_type, count(*) AS movement_count
FROM v_movements GROUP BY doc_type ORDER BY doc_type;
SELECT count(*) AS product_count FROM products;

-- 3. Можно ли проследить складскую операцию до конкретного документа.
SELECT movement_id, occurred_at, doc_no, doc_type, product_id, quantity,
       from_warehouse_id, to_warehouse_id
FROM v_movements ORDER BY occurred_at DESC, movement_id DESC LIMIT 10;

-- 4. Не уходил ли запас в минус в какой-либо момент истории.
WITH running AS (
    SELECT warehouse_id, product_id, occurred_at, movement_id,
           sum(delta) OVER (
               PARTITION BY warehouse_id, product_id
               ORDER BY occurred_at, movement_id ROWS UNBOUNDED PRECEDING
           ) AS on_hand
    FROM v_stock_entries
)
SELECT * FROM running WHERE on_hand < 0 LIMIT 20;

-- 5. Сходятся ли остатки компании в целом.
SELECT
  (SELECT coalesce(sum(quantity), 0) FROM v_stock_balance) AS total_balance,
  coalesce(sum(quantity) FILTER (WHERE doc_type = 'receipt'), 0)
    - coalesce(sum(quantity) FILTER (WHERE doc_type = 'shipment'), 0)
    AS receipts_minus_shipments
FROM v_movements;

-- 6. Какие существующие товары были изменены.
-- Для точной сверки подставьте SKU, которые генератор вывел перед UPDATE.
SELECT sku, name, created_at, modified_at
FROM products ORDER BY modified_at DESC, sku LIMIT 20;