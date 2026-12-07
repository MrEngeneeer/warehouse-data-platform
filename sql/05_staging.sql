/* Инициализация Staging слоя*/

CREATE SCHEMA IF NOT EXISTS stg;

CREATE TABLE stg.batch (
    batch_no bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id uuid NOT NULL UNIQUE,
    mode text NOT NULL CHECK (mode IN ('initial','incremental')),
    status text NOT NULL CHECK (status IN ('staged','loading','success','failed')),
    upper_ts timestamptz NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    error_message text
);

CREATE TABLE stg.raw_row (
    batch_id uuid NOT NULL REFERENCES stg.batch(batch_id),
    source_table text NOT NULL,
    source_id bigint NOT NULL,
    source_modified_at timestamptz NOT NULL,
    extracted_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    payload jsonb NOT NULL,
    PRIMARY KEY (batch_id, source_table, source_id)
);

CREATE TABLE stg.current_row (
    source_table text NOT NULL,
    source_id bigint NOT NULL,
    source_modified_at timestamptz NOT NULL,
    payload jsonb NOT NULL,
    PRIMARY KEY (source_table, source_id)
);

CREATE TABLE stg.watermark (
    source_table text PRIMARY KEY,
    next_from timestamptz NOT NULL
);

-- Привязка к исторической версии товара для уже опубликованных движений.
CREATE TABLE stg.fact_product_binding (
    movement_id bigint PRIMARY KEY,
    product_key bigint NOT NULL,
    product_version bigint NOT NULL
);
