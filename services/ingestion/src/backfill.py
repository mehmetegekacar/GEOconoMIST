"""Plan missing historical GDELT Events datasets for backfill."""

from __future__ import annotations

import logging
import re
from datetime import datetime, timedelta, timezone

import requests

from src.discovery import DatasetMetadata, parse_manifest
from src.storage import S3Storage

logger = logging.getLogger(__name__)

HISTORICAL_MANIFEST_URL = (
    "https://data.gdeltproject.org/gdeltv2/masterfilelist.txt"
)
DEFAULT_LOOKBACK = timedelta(hours=24)
DEFAULT_MINIMUM_AGE = timedelta(minutes=35)
DEFAULT_RANGE_BYTES = 100_000
DEFAULT_MAX_RANGE_BYTES = 5_000_000
_CONTENT_RANGE = re.compile(r"^bytes (\d+)-(\d+)/(\d+)$")


def plan_backfill(
    storage: S3Storage,
    *,
    lookback: timedelta = DEFAULT_LOOKBACK,
    minimum_age: timedelta = DEFAULT_MINIMUM_AGE,
    now: datetime | None = None,
    manifest_url: str = HISTORICAL_MANIFEST_URL,
    range_bytes: int = DEFAULT_RANGE_BYTES,
    max_range_bytes: int = DEFAULT_MAX_RANGE_BYTES,
) -> list[DatasetMetadata]:
    """Return missing Events archives after fetching enough manifest history."""
    if lookback <= timedelta(0) or minimum_age < timedelta(0):
        raise ValueError("lookback must be positive and minimum_age non-negative")
    if range_bytes <= 0 or max_range_bytes <= 0 or range_bytes > max_range_bytes:
        raise ValueError("range_bytes must be positive and no greater than max_range_bytes")
    current_time = now or datetime.now(timezone.utc)
    if current_time.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    current_time = current_time.astimezone(timezone.utc)
    range_start = current_time - lookback
    eligible_before = current_time - minimum_age
    if eligible_before < range_start:
        logger.info(
            "Historical backfill plan: eligible window is empty; "
            "discovered=0 existing=0 missing=0 malformed=0"
        )
        return []

    requested_bytes = range_bytes
    while True:
        content, range_start_byte = _fetch_manifest_suffix(
            manifest_url, requested_bytes
        )
        logger.info(
            "Retrieved %d historical manifest bytes (requested suffix=%d)",
            len(content),
            requested_bytes,
        )
        discovered, malformed_count, timestamps = _parse_events(
            content, discard_first_line=range_start_byte > 0
        )
        covers_start = any(timestamp <= range_start for timestamp in timestamps)
        covers_end = any(timestamp >= eligible_before for timestamp in timestamps)
        if covers_start and covers_end:
            break
        if requested_bytes >= max_range_bytes:
            raise RuntimeError(
                "Historical manifest range does not cover the requested window "
                f"({range_start.isoformat()} through {eligible_before.isoformat()}); "
                f"retrieved up to {requested_bytes} bytes"
            )
        requested_bytes = min(requested_bytes * 2, max_range_bytes)
        logger.info(
            "Historical manifest coverage is insufficient; retrying with %d bytes",
            requested_bytes,
        )

    eligible = [
        metadata
        for metadata in discovered
        if range_start <= _dataset_timestamp(metadata) <= eligible_before
    ]
    existing_filenames = storage.list_dataset_filenames(
        range_start, eligible_before + timedelta(microseconds=1)
    )
    missing = sorted(
        (item for item in eligible if item.filename not in existing_filenames),
        key=_dataset_timestamp,
    )
    existing_count = len(eligible) - len(missing)
    logger.info(
        "Historical backfill plan: discovered=%d existing=%d missing=%d malformed=%d",
        len(eligible),
        existing_count,
        len(missing),
        malformed_count,
    )
    logger.info("Historical backfill has %d missing datasets", len(missing))
    return missing


def _fetch_manifest_suffix(url: str, requested_bytes: int) -> tuple[bytes, int]:
    response = requests.get(
        url,
        headers={
            "Range": f"bytes=-{requested_bytes}",
            "Accept-Encoding": "identity",
        },
        timeout=(5, 60),
    )
    try:
        if response.status_code != 206:
            raise RuntimeError(
                "Historical manifest server must return HTTP 206 for a byte-range "
                f"request, received {response.status_code}"
            )
        response.raise_for_status()
        content_range = response.headers.get("Content-Range", "")
        match = _CONTENT_RANGE.fullmatch(content_range.strip())
        if match is None:
            raise ValueError(f"Invalid Content-Range header: {content_range!r}")
        start, end, total = map(int, match.groups())
        content = response.content
        if start > end or end >= total or len(content) != end - start + 1:
            raise ValueError(
                "Content-Range does not match the returned manifest body "
                f"(header={content_range!r}, body_bytes={len(content)})"
            )
        expected_start = max(total - requested_bytes, 0)
        if start != expected_start or end != total - 1:
            raise ValueError(
                "Content-Range does not describe the requested suffix "
                f"(header={content_range!r}, requested_bytes={requested_bytes})"
            )
        return content, start
    finally:
        response.close()


def _parse_events(
    content: bytes, *, discard_first_line: bool
) -> tuple[list[DatasetMetadata], int, list[datetime]]:
    lines = content.splitlines()
    if discard_first_line and lines:
        lines = lines[1:]

    discovered: list[DatasetMetadata] = []
    timestamps: list[datetime] = []
    malformed_count = 0
    for line_number, raw_line in enumerate(lines, start=1):
        if not raw_line.strip():
            continue
        line = raw_line.decode("utf-8")
        try:
            entry = parse_manifest(line)[0]
        except ValueError as error:
            malformed_count += 1
            logger.warning(
                "Skipping malformed historical manifest line %d in retrieved "
                "range: %s (%s)",
                line_number,
                line,
                error,
            )
            continue
        if not entry.filename.endswith(".export.CSV.zip"):
            continue
        timestamp = _dataset_timestamp(entry)
        if timestamp is None:
            logger.warning(
                "Ignoring Events filename without a valid UTC timestamp "
                "in retrieved-range line %d: %s",
                line_number,
                entry.filename,
            )
            continue
        discovered.append(entry)
        timestamps.append(timestamp)
    return discovered, malformed_count, timestamps


def _dataset_timestamp(metadata: DatasetMetadata) -> datetime | None:
    try:
        return datetime.strptime(
            metadata.filename.removesuffix(".export.CSV.zip"), "%Y%m%d%H%M%S"
        ).replace(tzinfo=timezone.utc)
    except ValueError:
        return None
