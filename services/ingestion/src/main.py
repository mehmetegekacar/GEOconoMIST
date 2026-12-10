"""Configure and run the complete GDELT ingestion pipeline."""

import logging
import os
from datetime import timedelta

from src.backfill import plan_backfill
from src.scheduler import DatasetScheduler
from src.storage import S3Storage


def initialize_scheduler() -> DatasetScheduler:
    """Create the live scheduler and queue its startup backfill plan."""
    bucket = os.getenv("GDELT_S3_BUCKET") or os.getenv("S3_BUCKET")
    region = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")
    if not bucket:
        raise RuntimeError("Set GDELT_S3_BUCKET (or S3_BUCKET) to the destination bucket")
    if not region:
        raise RuntimeError("Set AWS_REGION (or AWS_DEFAULT_REGION) for the S3 client")

    storage = S3Storage(bucket=bucket, region=region)
    scheduler = DatasetScheduler(storage=storage)
    try:
        lookback_hours = float(os.getenv("GDELT_BACKFILL_LOOKBACK_HOURS", "24"))
        backfill = plan_backfill(
            storage,
            lookback=timedelta(hours=lookback_hours),
        )
        scheduler.enqueue_backfill(backfill)
    except Exception:
        logging.getLogger(__name__).exception(
            "Historical backfill planning failed; continuing live ingestion"
        )
    return scheduler


def main() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    scheduler = initialize_scheduler()
    logging.getLogger(__name__).info("GEOconoMIST ingestion service initialized")
    scheduler.run_forever()


if __name__ == "__main__":
    main()
