/*Создаёт карантин в staging*/
CREATE TABLE IF NOT EXISTS stg.quarantine (
    batch_id uuid NOT NULL REFERENCES stg.batch(batch_id),
    entity text NOT NULL,
    source_id bigint NOT NULL,
    reasons text[] NOT NULL CHECK (cardinality(reasons) > 0),
    payload jsonb NOT NULL,
    rejected_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    resolved_at timestamptz,
    PRIMARY KEY (batch_id, entity, source_id)
);