CREATE TABLE IF NOT EXISTS ops.ingestion_state (
    id              BIGSERIAL PRIMARY KEY,
    source_file     TEXT NOT NULL UNIQUE,
    source_hour     TEXT NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('pending', 'in_progress', 'complete', 'failed')),
    rows_loaded     INTEGER,
    started_at      TIMESTAMP,
    completed_at    TIMESTAMP,
    error_message   TEXT
);