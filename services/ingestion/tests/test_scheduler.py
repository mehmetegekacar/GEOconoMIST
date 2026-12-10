from datetime import datetime, timedelta, timezone
from hashlib import md5
from unittest.mock import Mock, patch

import requests

from src.discovery import DatasetMetadata
from src.scheduler import DatasetScheduler

UTC = timezone.utc
STAMP = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)
METADATA = DatasetMetadata(
    "https://example.com/20261209120000.export.CSV.zip",
    "20261209120000.export.CSV.zip",
    10,
    "a" * 32,
)


class SimulatedClock:
    def __init__(self, value):
        self.value = value

    def __call__(self):
        return self.value

    def advance(self, delta):
        self.value += delta


def make_scheduler(clock, download, storage=None, **kwargs):
    return DatasetScheduler(
        discover=lambda: METADATA,
        download=download,
        storage=storage or Mock(),
        clock=clock,
        sleep=lambda _seconds: None,
        **kwargs,
    )


def test_waits_until_35_minutes_after_timestamp_and_deduplicates():
    clock = SimulatedClock(STAMP + timedelta(minutes=34))
    download = Mock(return_value=b"dataset")
    scheduler = make_scheduler(clock, download)

    scheduler.run_once()
    scheduler.run_once()
    assert len(scheduler.pending) == 1
    download.assert_not_called()

    clock.advance(timedelta(minutes=1))
    scheduler.run_once()
    download.assert_called_once_with(METADATA)
    assert METADATA.url in scheduler.completed
    assert not scheduler.pending


def test_verified_bytes_are_uploaded_before_dataset_is_completed():
    payload = b"verified dataset"
    clock = SimulatedClock(STAMP + timedelta(minutes=35))
    download = Mock(return_value=payload)
    storage = Mock()
    scheduler = make_scheduler(clock, download, storage=storage)

    scheduler.run_once()

    storage.upload_dataset.assert_called_once_with(METADATA, payload)
    assert METADATA.url in scheduler.completed


def test_scheduler_downloads_using_mocked_http_request():
    payload = b"verified dataset"
    metadata = DatasetMetadata(
        METADATA.url,
        METADATA.filename,
        len(payload),
        md5(payload).hexdigest(),
    )
    clock = SimulatedClock(STAMP + timedelta(minutes=35))
    scheduler = DatasetScheduler(
        discover=lambda: metadata,
        storage=Mock(),
        clock=clock,
        sleep=lambda _seconds: None,
    )
    response = Mock(content=payload)

    with patch("src.download.requests.get", return_value=response):
        scheduler.run_once()

    assert metadata.url in scheduler.completed


def test_retries_http_404_every_five_minutes_until_available():
    clock = SimulatedClock(STAMP + timedelta(minutes=35))
    error_response = Mock(status_code=404)
    download = Mock(
        side_effect=[
            requests.HTTPError(response=error_response),
            b"dataset",
        ]
    )
    scheduler = make_scheduler(clock, download)

    scheduler.run_once()
    download.assert_called_once_with(METADATA)
    clock.advance(timedelta(minutes=4))
    scheduler.run_once()
    download.assert_called_once()
    clock.advance(timedelta(minutes=1))
    scheduler.run_once()
    assert download.call_count == 2
    assert METADATA.url in scheduler.completed


def test_flags_dataset_unavailable_after_24_hours():
    clock = SimulatedClock(STAMP + timedelta(minutes=35))
    error_response = Mock(status_code=404)
    download = Mock(side_effect=requests.HTTPError(response=error_response))
    scheduler = make_scheduler(clock, download)

    scheduler.run_once()
    clock.advance(timedelta(hours=23, minutes=45))
    scheduler.run_once()

    assert METADATA.url in scheduler.flagged_unavailable
    assert METADATA.url not in scheduler.pending


def test_transient_network_errors_have_bounded_retries():
    clock = SimulatedClock(STAMP + timedelta(minutes=35))
    download = Mock(side_effect=requests.Timeout("timeout"))
    scheduler = make_scheduler(clock, download, max_network_retries=2)

    scheduler.run_once()
    clock.advance(timedelta(minutes=5))
    scheduler.run_once()
    clock.advance(timedelta(minutes=5))
    scheduler.run_once()

    assert download.call_count == 3
    assert METADATA.url in scheduler.failed
    assert METADATA.url not in scheduler.pending


def test_non_404_http_error_is_bounded_and_logged_as_failure_state():
    clock = SimulatedClock(STAMP + timedelta(minutes=35))
    response = Mock(status_code=500)
    download = Mock(side_effect=requests.HTTPError(response=response))
    scheduler = make_scheduler(clock, download, max_network_retries=0)

    scheduler.run_once()

    assert METADATA.url in scheduler.failed
    assert not scheduler.pending


def test_s3_failure_keeps_dataset_pending_and_retries_without_crashing():
    clock = SimulatedClock(STAMP + timedelta(minutes=35))
    storage = Mock()
    storage.upload_dataset.side_effect = [OSError("S3 unavailable"), None]
    scheduler = make_scheduler(clock, Mock(return_value=b"dataset"), storage=storage)

    scheduler.run_once()
    assert METADATA.url not in scheduler.completed
    assert METADATA.url in scheduler.pending

    clock.advance(timedelta(minutes=5))
    scheduler.run_once()
    assert METADATA.url in scheduler.completed
    assert METADATA.url not in scheduler.pending
    assert storage.upload_dataset.call_count == 2


