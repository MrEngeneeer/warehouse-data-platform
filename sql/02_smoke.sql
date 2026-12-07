/* Проводит вручную 3 транзакции для тестов */

BEGIN;
SET LOCAL TIME ZONE 'UTC';
INSERT INTO categories (code, name) VALUES ('TEST-CAT', 'Периферия');
INSERT INTO products (sku, name, category_id)
SELECT 'TEST-KB', 'Клавиатура', id FROM categories WHERE code = 'TEST-CAT';
INSERT INTO suppliers (code, name) VALUES ('TEST-S', 'Учебный поставщик');
INSERT INTO warehouses (code, name) VALUES ('TEST-A', 'Склад A'), ('TEST-B', 'Склад B');

INSERT INTO documents
    (doc_no, doc_type, document_date, supplier_id, from_warehouse_id, to_warehouse_id)
SELECT v.doc_no, v.kind, DATE '2025-01-10', s.id, f.id, t.id
FROM (VALUES
    ('TEST-01', 'receipt',  'TEST-S', NULL,     'TEST-A'),
    ('TEST-02', 'transfer', NULL,     'TEST-A', 'TEST-B'),
    ('TEST-03', 'shipment', NULL,     'TEST-B', NULL)
) AS v(doc_no, kind, supplier_code, from_code, to_code)
LEFT JOIN suppliers s ON s.code = v.supplier_code
LEFT JOIN warehouses f ON f.code = v.from_code
LEFT JOIN warehouses t ON t.code = v.to_code;

INSERT INTO document_lines (document_id, line_no, product_id, quantity, unit_price)
SELECT d.id, 1, p.id, v.qty, v.price
FROM (VALUES ('TEST-01', 100, 1500.00), ('TEST-02', 30, NULL),
             ('TEST-03', 12, 1800.00)) AS v(doc_no, qty, price)
JOIN documents d ON d.doc_no = v.doc_no
JOIN products p ON p.sku = 'TEST-KB';

INSERT INTO stock_movements (line_id, occurred_at)
SELECT l.id, v.at_time::timestamptz
FROM (VALUES ('TEST-01','2025-01-10 09:00+00'), ('TEST-02','2025-01-10 10:00+00'),
             ('TEST-03','2025-01-10 11:00+00')) AS v(doc_no, at_time)
JOIN documents d ON d.doc_no = v.doc_no
JOIN document_lines l ON l.document_id = d.id;

SELECT w.code, b.quantity FROM v_stock_balance b
JOIN warehouses w ON w.id = b.warehouse_id
JOIN products p ON p.id = b.product_id
WHERE p.sku = 'TEST-KB' ORDER BY w.code;
ROLLBACK;