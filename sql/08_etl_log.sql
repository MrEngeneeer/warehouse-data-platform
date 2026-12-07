/* Создаёт журнал запусков */
CREATE TABLE IF NOT EXISTS stg.etl_run (
    run_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id uuid REFERENCES stg.batch(batch_id),
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    status text NOT NULL CHECK (status IN ('running','success','failed','interrupted')),
    rows_read bigint NOT NULL DEFAULT 0,
    rows_loaded bigint NOT NULL DEFAULT 0,
    rows_rejected bigint NOT NULL DEFAULT 0,
    error_message text
);
CREATE INDEX IF NOT EXISTS etl_run_batch_idx ON stg.etl_run(batch_id, run_id);
