import logging
from src.config import Config
from src.etl.bronze.extract import stream_events, build_url
from src.etl.bronze.load import load_to_bronze

logging.basicConfig(level=Config.LOG_LEVEL, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def run(year: int, month: int, day: int, hour: int):
    _, filename = build_url(year, month, day, hour)
    source_hour = f"{year}-{month:02d}-{day:02d}-{hour:02d}"
    logger.info(f"Starting pipeline for {source_hour}")

    event_stream = stream_events(year, month, day, hour)
    rows = load_to_bronze(event_stream, filename, source_hour)
    logger.info(f"Done. {rows} rows loaded to bronze.")


if __name__ == "__main__":
    run(2024, 1, 15, 10)