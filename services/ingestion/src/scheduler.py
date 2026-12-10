"""Poll GDELT and schedule in-memory dataset downloads."""

from __future__ import annotations

import logging
import re
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable

import requests

from src.discovery import DatasetMetadata, discover_events
from src.download import download_dataset
from src.storage import S3Storage

logger = logging.getLogger(__name__)
MAX_BACKFILL_PER_CYCLE = 10


@dataclass
class PendingDataset:
    """Metadata and retry state for a dataset waiting to be downloaded."""

    metadata: DatasetMetadata
    timestamp: datetime
    eligible_at: datetime
    deadline: datetime
    next_attempt_at: datetime
    network_retries: int = 0


class DatasetScheduler:
    """Poll for Events datasets and download them when they become available."""

    def __init__(
        self,
        *,
        poll_interval: timedelta = timedelta(minutes=5),
        download_delay: timedelta = timedelta(minutes=35),
        retry_interval: timedelta = timedelta(minutes=5),
        availability_timeout: timedelta = timedelta(hours=24),
        max_network_retries: int = 3,
        discover: Callable[[], DatasetMetadata] = discover_events,
        download: Callable[[DatasetMetadata], bytes] = download_dataset,
        storage: S3Storage,
        clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        """Create a scheduler with configurable timing and injectable I/O."""
        if min(
            poll_interval.total_seconds(),
            download_delay.total_seconds(),
            retry_interval.total_seconds(),
            availability_timeout.total_seconds(),
        ) <= 0:
            raise ValueError("Scheduler timing intervals must be positive")
        if max_network_retries < 0:
            raise ValueError("max_network_retries must be non-negative")

        self.poll_interval = poll_interval
        self.download_delay = download_delay
        self.retry_interval = retry_interval
        self.availability_timeout = availability_timeout
        self.max_network_retries = max_network_retries
        self.discover = discover
        self.download = download
        self.storage = storage
        self.clock = clock
        self.sleep = sleep
        self.pending: dict[str, PendingDataset] = {}
        self.backfill_urls: set[str] = set()
        self.completed: set[str] = set()
        self.failed: set[str] = set()
        self.flagged_unavailable: set[str] = set()

    def run_once(self) -> None:
        """Poll discovery and process any pending datasets due at the current time."""
        now = self._utc_now()
        try:
            metadata = self.discover()
        except requests.RequestException:
            logger.exception("Failed to poll the GDELT manifest")
        except ValueError:
            # Discovery uses ValueError when no Events dataset is listed.
            logger.info("No Events dataset is currently listed in the manifest")
        else:
            self._enqueue(metadata, now)

        for key, pending in list(self.pending.items()):
            if now >= pending.deadline:
                self.flagged_unavailable.add(key)
                logger.error(
                    "Dataset %s remained unavailable for 24 hours; flagging it",
                    pending.metadata.filename,
                )
                del self.pending[key]
                self.backfill_urls.discard(key)

        live_due = [
            key
            for key, pending in self.pending.items()
            if key not in self.backfill_urls and now >= pending.next_attempt_at
        ]
        backfill_due = sorted(
            (
                key
                for key in self.backfill_urls
                if key in self.pending
                and now >= self.pending[key].next_attempt_at
            ),
            key=lambda key: self.pending[key].timestamp,
        )[:MAX_BACKFILL_PER_CYCLE]
        for key in live_due + backfill_due:
            pending = self.pending.get(key)
            if pending is not None:
                self._attempt_download(key, pending, now)

    def run_forever(self) -> None:
        """Run scheduler cycles, sleeping for the configured polling interval."""
        while True:
            self.run_once()
            self.sleep(self.poll_interval.total_seconds())

    def _enqueue(self, metadata: DatasetMetadata, now: datetime) -> None:
        if (
            metadata.url in self.pending
            or metadata.url in self.completed
            or metadata.url in self.failed
            or metadata.url in self.flagged_unavailable
        ):
            return

        timestamp = self._dataset_timestamp(metadata)
        if timestamp is None:
            logger.error(
                "Cannot schedule dataset %s: filename lacks a UTC timestamp",
                metadata.filename,
            )
            return

        eligible_at = timestamp + self.download_delay
        deadline = timestamp + self.availability_timeout
        self.pending[metadata.url] = PendingDataset(
            metadata=metadata,
            timestamp=timestamp,
            eligible_at=eligible_at,
            deadline=deadline,
            next_attempt_at=eligible_at,
        )
        logger.info(
            "Queued dataset %s; first download attempt at %s UTC",
            metadata.filename,
            eligible_at.isoformat(),
        )

    def enqueue_backfill(self, datasets: list[DatasetMetadata]) -> None:
        """Queue historical datasets chronologically, ignoring known URLs."""
        now = self._utc_now()
        for metadata in sorted(
            datasets,
            key=lambda item: self._dataset_timestamp(item)
            or datetime.max.replace(tzinfo=timezone.utc),
        ):
            if metadata.url in self.pending:
                self.backfill_urls.add(metadata.url)
                continue
            before = len(self.pending)
            self._enqueue(metadata, now)
            if len(self.pending) > before:
                self.backfill_urls.add(metadata.url)
        logger.info(
            "Queued %d historical datasets; %d are pending backfill",
            len(datasets),
            len(self.backfill_urls),
        )

    def _attempt_download(
        self, key: str, pending: PendingDataset, now: datetime
    ) -> None:
        logger.info("Attempting download of dataset %s", pending.metadata.filename)
        try:
            data = self.download(pending.metadata)
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code == 404:
                pending.next_attempt_at = now + self.retry_interval
                logger.info(
                    "Dataset %s is not available yet (HTTP 404); retry at %s UTC",
                    pending.metadata.filename,
                    pending.next_attempt_at.isoformat(),
                )
                return
            self._retry_network_error(pending, now, exc)
        except (requests.ConnectionError, requests.Timeout) as exc:
            self._retry_network_error(pending, now, exc)
        else:
            try:
                self.storage.upload_dataset(pending.metadata, data)
            except Exception:
                pending.next_attempt_at = now + self.retry_interval
                logger.exception(
                    "Failed to store dataset %s; retry at %s UTC",
                    pending.metadata.filename,
                    pending.next_attempt_at.isoformat(),
                )
                return
            observed_delay = now - pending.timestamp
            logger.info(
                "Downloaded dataset %s after an availability delay of %.1f seconds",
                pending.metadata.filename,
                observed_delay.total_seconds(),
            )
            logger.info("Download attempt succeeded for %s", pending.metadata.filename)
            self.completed.add(key)
            del self.pending[key]
            self.backfill_urls.discard(key)

    def _retry_network_error(
        self, pending: PendingDataset, now: datetime, error: Exception
    ) -> None:
        if pending.network_retries >= self.max_network_retries:
            logger.error(
                "Network retries exhausted for dataset %s: %s",
                pending.metadata.filename,
                error,
            )
            self.failed.add(pending.metadata.url)
            self.pending.pop(pending.metadata.url, None)
            self.backfill_urls.discard(pending.metadata.url)
            return

        pending.network_retries += 1
        pending.next_attempt_at = now + self.retry_interval
        logger.warning(
            "Transient network error downloading %s; retry %d/%d at %s UTC: %s",
            pending.metadata.filename,
            pending.network_retries,
            self.max_network_retries,
            pending.next_attempt_at.isoformat(),
            error,
        )

    @staticmethod
    def _dataset_timestamp(metadata: DatasetMetadata) -> datetime | None:
        match = re.match(r"^(\d{14})\.export\.CSV\.zip$", metadata.filename)
        if match is None:
            return None
        try:
            return datetime.strptime(match.group(1), "%Y%m%d%H%M%S").replace(
                tzinfo=timezone.utc
            )
        except ValueError:
            return None

    def _utc_now(self) -> datetime:
        now = self.clock()
        if now.tzinfo is None:
            raise ValueError("Scheduler clock must return a timezone-aware datetime")
        return now.astimezone(timezone.utc)
