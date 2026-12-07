/* Инициализация OLTP-системы для PostgreSQL*/

BEGIN;

CREATE TABLE categories (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code text NOT NULL UNIQUE,
    name text NOT NULL
);
CREATE TABLE products (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sku text NOT NULL UNIQUE,
    name text NOT NULL,
    category_id bigint NOT NULL REFERENCES categories(id)
);
CREATE TABLE suppliers (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code text NOT NULL UNIQUE,
    name text NOT NULL
);
CREATE TABLE warehouses (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code text NOT NULL UNIQUE,
    name text NOT NULL
);
CREATE TABLE documents (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    doc_no text NOT NULL UNIQUE,
    doc_type text NOT NULL,
    document_date date NOT NULL,
    supplier_id bigint REFERENCES suppliers(id),
    from_warehouse_id bigint REFERENCES warehouses(id),
    to_warehouse_id bigint REFERENCES warehouses(id),
    CHECK (
        (doc_type = 'receipt' AND supplier_id IS NOT NULL
         AND from_warehouse_id IS NULL AND to_warehouse_id IS NOT NULL)
        OR
        (doc_type = 'shipment' AND supplier_id IS NULL
         AND from_warehouse_id IS NOT NULL AND to_warehouse_id IS NULL)
        OR
        (doc_type = 'transfer' AND supplier_id IS NULL
         AND from_warehouse_id IS NOT NULL AND to_warehouse_id IS NOT NULL
         AND from_warehouse_id <> to_warehouse_id)
    )
);
CREATE TABLE document_lines (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    document_id bigint NOT NULL REFERENCES documents(id),
    line_no integer NOT NULL CHECK (line_no > 0),
    product_id bigint NOT NULL REFERENCES products(id),
    quantity integer NOT NULL CHECK (quantity > 0),
    unit_price numeric(14,2) CHECK (unit_price >= 0),
    UNIQUE (document_id, line_no)
);
CREATE TABLE stock_movements (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    line_id bigint NOT NULL UNIQUE REFERENCES document_lines(id),
    occurred_at timestamptz NOT NULL
);
CREATE INDEX stock_movements_occurred_idx ON stock_movements (occurred_at);

CREATE FUNCTION touch_modified_at() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.created_at := OLD.created_at;
    NEW.modified_at := clock_timestamp();
    RETURN NEW;
END;
$$;

/* Одинаковые технические поля и триггер для семи исходных таблиц. */
DO $$
DECLARE
    tbl text;
BEGIN
    FOREACH tbl IN ARRAY ARRAY[
        'categories', 'products', 'suppliers', 'warehouses',
        'documents', 'document_lines', 'stock_movements'
    ] LOOP
        EXECUTE format(
            'ALTER TABLE %I
             ADD COLUMN created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
             ADD COLUMN modified_at timestamptz NOT NULL DEFAULT clock_timestamp()', tbl
        );
        EXECUTE format(
            'CREATE TRIGGER touch_modified BEFORE UPDATE ON %I
             FOR EACH ROW EXECUTE FUNCTION touch_modified_at()', tbl
        );
        EXECUTE format('CREATE INDEX ON %I (modified_at, id)', tbl);
    END LOOP;
END;
$$;

CREATE VIEW v_movements AS
SELECT m.id AS movement_id, m.occurred_at, d.doc_no, d.doc_type, d.supplier_id,
       d.from_warehouse_id, d.to_warehouse_id, l.product_id, l.quantity, l.unit_price
FROM stock_movements m
JOIN document_lines l ON l.id = m.line_id
JOIN documents d ON d.id = l.document_id;

CREATE VIEW v_stock_entries AS
SELECT movement_id, occurred_at, product_id, to_warehouse_id AS warehouse_id,
       quantity AS delta
FROM v_movements WHERE to_warehouse_id IS NOT NULL
UNION ALL
SELECT movement_id, occurred_at, product_id, from_warehouse_id AS warehouse_id,
       -quantity AS delta
FROM v_movements WHERE from_warehouse_id IS NOT NULL;

CREATE VIEW v_stock_balance AS
SELECT warehouse_id, product_id, SUM(delta) AS quantity
FROM v_stock_entries
GROUP BY warehouse_id, product_id;

COMMIT;
