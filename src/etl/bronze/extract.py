import gzip
import io
import json
import logging
import requests
from src.config import Config

logger = logging.getLogger(__name__)

# Note: This module focuses solely on extracting and streaming data from GH Archive.
def build_url(year: int, month: int, day: int, hour: int) -> tuple[str, str]:
    filename = f"{year}-{month:02d}-{day:02d}-{hour}.json.gz"
    return f"{Config.GH_ARCHIVE_BASE_URL}/{filename}", filename

# This function is designed to be memory efficient by streaming data directly from the GH Archive endpoint without saving it to disk. It reads the gzip-compressed response in chunks, processes it line by line, and yields only the events that match the allowed event types defined in the configuration.
def stream_events(year: int, month: int, day: int, hour: int):
    """Stream events directly from GH Archive into memory — no local file saved."""
    url, filename = build_url(year, month, day, hour)
    logger.info(f"Streaming: {url}")

    response = requests.get(url, stream=True, timeout=60)
    response.raise_for_status()

    buffer = io.BytesIO() # Read the response content into an in-memory buffer
    for chunk in response.iter_content(chunk_size=8192):
        buffer.write(chunk)
    buffer.seek(0)

    total = 0
    skipped = 0
    with gzip.open(buffer, "rt", encoding="utf-8") as f: # Open the gzip file directly from the in-memory buffer
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                event = json.loads(line)
                if event.get("type") in Config.ALLOWED_EVENT_TYPES:
                    total += 1
                    yield event, filename
            except json.JSONDecodeError:
                skipped += 1

    logger.info(f"Streamed {total} matching events from {filename} ({skipped} invalid lines skipped)")