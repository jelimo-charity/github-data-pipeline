CREATE TABLE IF NOT EXISTS bronze.events_raw (
    id               BIGSERIAL PRIMARY KEY,
    event_id         TEXT,
    event_type       TEXT,
    actor_id         BIGINT,
    actor_login      TEXT,
    repo_id          BIGINT,
    repo_name        TEXT,
    org_id           BIGINT,
    org_login        TEXT,
    event_created_at TEXT,
    payload          JSONB NOT NULL,
    source_file      TEXT,
    source_hour      TEXT,
    ingested_at      TIMESTAMP DEFAULT NOW(),
    batch_id         TEXT,
    CONSTRAINT uq_events_raw UNIQUE (event_id, source_file)
);

CREATE INDEX IF NOT EXISTS idx_bronze_event_type ON bronze.events_raw (event_type);
CREATE INDEX IF NOT EXISTS idx_bronze_source_hour ON bronze.events_raw (source_hour);