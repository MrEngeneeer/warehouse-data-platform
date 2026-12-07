/* Полное извлечение в staging */
BEGIN ISOLATION LEVEL READ COMMITTED;

CREATE TEMP TABLE stage_run (batch_id uuid PRIMARY KEY) ON COMMIT DROP;

DO $$
DECLARE
    run_id uuid;
    relation_name text;
    pending stg.batch%ROWTYPE;
BEGIN
    LOCK TABLE stg.batch IN SHARE ROW EXCLUSIVE MODE;

    SELECT * INTO pending FROM stg.batch
    WHERE status <> 'success' ORDER BY batch_no LIMIT 1;

    IF FOUND THEN
        IF pending.status = 'staged' AND pending.mode = 'initial' THEN
            INSERT INTO stage_run VALUES (pending.batch_id);
            RAISE NOTICE 'Полный пакет % уже подготовлен. Возвращён прежний результат.', pending.batch_id;
            RETURN;
        END IF;
        RAISE EXCEPTION 'Сначала завершите пакет % (статус %).', pending.batch_id, pending.status;
    END IF;

    LOCK TABLE public.categories, public.products, public.suppliers, public.warehouses,
               public.documents, public.document_lines, public.stock_movements IN SHARE MODE;

    run_id := gen_random_uuid();
    INSERT INTO stage_run VALUES (run_id);
    INSERT INTO stg.batch (batch_id, mode, status, upper_ts)
    VALUES (run_id, 'initial', 'staged', clock_timestamp());

    FOREACH relation_name IN ARRAY ARRAY[
        'categories', 'products', 'suppliers', 'warehouses',
        'documents', 'document_lines', 'stock_movements'
    ] LOOP
        EXECUTE format(
            'INSERT INTO stg.raw_row
                (batch_id, source_table, source_id, source_modified_at, payload)
             SELECT $1, $2, s.id, s.modified_at, to_jsonb(s)
             FROM public.%I AS s', relation_name)
        USING run_id, relation_name;
    END LOOP;

    INSERT INTO stg.current_row AS c
        (source_table, source_id, source_modified_at, payload)
    SELECT source_table, source_id, source_modified_at, payload
    FROM stg.raw_row WHERE batch_id = run_id
    ON CONFLICT (source_table, source_id) DO UPDATE
        SET source_modified_at = EXCLUDED.source_modified_at, payload = EXCLUDED.payload
        WHERE (c.source_modified_at, c.payload)
              IS DISTINCT FROM (EXCLUDED.source_modified_at, EXCLUDED.payload);
END;
$$;

-- Семь строк результата, включая пустые таблицы.
SELECT b.batch_id, b.batch_no, b.status, t.source_table, count(r.source_id) AS rows_in_batch
FROM stage_run u
JOIN stg.batch b USING (batch_id)
CROSS JOIN (VALUES ('categories'), ('products'), ('suppliers'), ('warehouses'),
                   ('documents'), ('document_lines'), ('stock_movements')) AS t(source_table)
LEFT JOIN stg.raw_row r ON r.batch_id = b.batch_id AND r.source_table = t.source_table
GROUP BY b.batch_id, b.batch_no, b.status, t.source_table
ORDER BY t.source_table;

COMMIT;
