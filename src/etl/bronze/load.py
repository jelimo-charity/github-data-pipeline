import json
import logging
import uuid # For generating unique batch IDs
from datetime import datetime, timezone
from sqlalchemy import create_engine, text
from src.config import Config

logger = logging.getLogger(__name__)

engine = create_engine(Config.DATABASE_URL)

# This module focuses on loading the extracted events into the Bronze layer of the data warehouse. It includes functions for parsing raw event data, inserting batches of events into the database, and tracking the ingestion status of each source file to ensure idempotency and facilitate monitoring.
def _parse_row(event: dict, filename: str, source_hour: str, batch_id: str) -> dict:
    actor = event.get("actor") or {}
    repo = event.get("repo") or {}
    org = event.get("org") or {}
    return {
        "event_id":         event.get("id"),
        "event_type":       event.get("type"),
        "actor_id":         actor.get("id"),
        "actor_login":      actor.get("login"),
        "repo_id":          repo.get("id"),
        "repo_name":        repo.get("name"),
        "org_id":           org.get("id"),
        "org_login":        org.get("login"),
        "event_created_at": event.get("created_at"),
        "payload": json.dumps(event.get("payload") or {}),
        "source_file":      filename,
        "source_hour":      source_hour,
        "batch_id":         batch_id,
    }

# The `_insert_batch` function takes a list of parsed event dictionaries and performs a bulk insert into the `bronze.events_raw` table. It uses an `ON CONFLICT` clause to ensure that duplicate events (based on `event_id` and `source_file`) are not inserted multiple times, which is crucial for maintaining data integrity in case of retries or reprocessing of the same source file.
def _insert_batch(conn, batch: list[dict]) -> None:
    conn.execute(
        text("""
            INSERT INTO bronze.events_raw (
                event_id, event_type, actor_id, actor_login,
                repo_id, repo_name, org_id, org_login,
                event_created_at, payload,
                source_file, source_hour, batch_id
            ) VALUES (
                :event_id, :event_type, :actor_id, :actor_login,
                :repo_id, :repo_name, :org_id, :org_login,
                :event_created_at, CAST(:payload AS jsonb),
                :source_file, :source_hour, :batch_id
            )
            ON CONFLICT (event_id, source_file) DO NOTHING
        """),
        batch,
    )

# The `_mark_status` function is responsible for updating the ingestion status of each source file in the `ops.ingestion_state` table. It records whether the ingestion is in progress, complete, or failed, along with the number of rows loaded and any error messages if applicable. This allows for robust monitoring and troubleshooting of the data pipeline.
def _mark_status(conn, filename: str, source_hour: str, status: str,
                 rows: int = None, error: str = None) -> None:
    now = datetime.now(timezone.utc)
    conn.execute(
        text("""
            INSERT INTO ops.ingestion_state (source_file, source_hour, status, rows_loaded, started_at, completed_at, error_message)
            VALUES (:source_file, :source_hour, :status, :rows, :started_at, :completed_at, :error)
            ON CONFLICT (source_file) DO UPDATE SET
                status       = EXCLUDED.status,
                rows_loaded  = EXCLUDED.rows_loaded,
                completed_at = EXCLUDED.completed_at,
                error_message= EXCLUDED.error_message
        """),
        {
            "source_file": filename,
            "source_hour": source_hour,
            "status":      status,
            "rows":        rows,
            "started_at":  now if status == "in_progress" else None,
            "completed_at": now if status in ("complete", "failed") else None,
            "error":       error,
        },
    )

# The `is_already_loaded` function checks the ingestion state of a given source file to determine if it has already been successfully loaded into the Bronze layer. This is crucial for ensuring that the pipeline can be safely re-run without creating duplicate records, and it allows for efficient handling of retries in case of transient failures.
def is_already_loaded(filename: str) -> bool:
    with engine.connect() as conn:
        result = conn.execute(
            text("SELECT status FROM ops.ingestion_state WHERE source_file = :f"),
            {"f": filename},
        ).fetchone()
    return result is not None and result[0] == "complete"


def load_to_bronze(event_stream, filename: str, source_hour: str) -> int:
    if is_already_loaded(filename):
        logger.info(f"Skipping already loaded: {filename}")
        return 0

    batch_id = str(uuid.uuid4())
    batch = []
    total = 0

    with engine.begin() as conn:
        _mark_status(conn, filename, source_hour, "in_progress")

    try:
        with engine.begin() as conn:
            for event, fname in event_stream:
                batch.append(_parse_row(event, fname, source_hour, batch_id))
                if len(batch) >= Config.BRONZE_BATCH_SIZE:
                    _insert_batch(conn, batch)
                    total += len(batch)
                    logger.info(f"Inserted batch of {len(batch)} — total so far: {total}")
                    batch.clear()

            if batch:
                _insert_batch(conn, batch)
                total += len(batch)

        with engine.begin() as conn:
            _mark_status(conn, filename, source_hour, "complete", rows=total)

        logger.info(f"Bronze load complete: {filename} — {total} rows")
        return total

    except Exception as e:
        with engine.begin() as conn:
            _mark_status(conn, filename, source_hour, "failed", error=str(e))
        logger.error(f"Bronze load failed: {filename} — {e}")
        raise