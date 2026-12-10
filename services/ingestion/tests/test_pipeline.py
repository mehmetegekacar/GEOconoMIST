from datetime import datetime, timedelta, timezone
from hashlib import md5
from unittest.mock import Mock, patch

from src.backfill import plan_backfill
from src.discovery import DatasetMetadata
from src.scheduler import DatasetScheduler
from src.storage import S3Storage

UTC = timezone.utc
NOW = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
CHECKSUM = "abcdef0123456789abcdef0123456789"
PAYLOAD = b"verified historical archive"
PAYLOAD_CHECKSUM = md5(PAYLOAD).hexdigest()


def manifest_line(timestamp, size=len(PAYLOAD), checksum=PAYLOAD_CHECKSUM):
    filename = f"{timestamp}.export.CSV.zip"
    return f"{size} {checksum} https://example.com/{filename}"


def test_backfill_planner_to_scheduler_uses_mocked_http_and_s3():
    manifest = "\n".join(
        [
            manifest_line("20261210104500"),  # coverage before lookback start
            manifest_line("20261210110000"),
            manifest_line("20261210111500"),
            manifest_line("20261210113000"),  # coverage beyond age cutoff
        ]
    ).encode() + b"\n"
    manifest_response = Mock(status_code=206, content=manifest)
    manifest_response.headers = {
        "Content-Range": f"bytes 0-{len(manifest) - 1}/{len(manifest)}"
    }

    s3_client = Mock()
    paginator = Mock()
    paginator.paginate.return_value = [{}]
    s3_client.get_paginator.return_value = paginator
    storage = S3Storage("test-bucket", "us-east-1", s3_client)

    def http_get(url, **kwargs):
        if url == "https://data.gdeltproject.org/gdeltv2/masterfilelist.txt":
            return manifest_response
        return Mock(content=PAYLOAD)

    with patch("src.backfill.requests.get", side_effect=http_get):
        backfill = plan_backfill(
            storage, now=NOW, lookback=timedelta(hours=1)
        )
        assert [item.filename for item in backfill] == [
            "20261210110000.export.CSV.zip",
            "20261210111500.export.CSV.zip",
        ]
        scheduler = DatasetScheduler(
            storage=storage,
            discover=lambda: backfill[0],  # overlaps backfill; must not duplicate it
            clock=lambda: NOW,
            sleep=lambda _seconds: None,
        )
        scheduler.enqueue_backfill(backfill)
        scheduler.run_once()

    assert s3_client.put_object.call_count == 2
    assert {call.kwargs["Body"] for call in s3_client.put_object.call_args_list} == {
        PAYLOAD
    }
    assert scheduler.completed == {item.url for item in backfill}
    assert manifest_response.close.called


def test_scheduler_processes_backfill_chronologically_with_ten_item_cap():
    datasets = [
        DatasetMetadata(
            f"https://example.com/{(NOW - timedelta(minutes=47 - i)).strftime('%Y%m%d%H%M%S')}.export.CSV.zip",
            f"{(NOW - timedelta(minutes=47 - i)).strftime('%Y%m%d%H%M%S')}.export.CSV.zip",
            1,
            CHECKSUM,
        )
        for i in reversed(range(12))
    ]
    downloads = []

    def download(metadata):
        downloads.append(metadata.filename)
        return b"data"

    scheduler = DatasetScheduler(
        storage=Mock(),
        discover=lambda: (_ for _ in ()).throw(ValueError("no live dataset")),
        download=download,
        clock=lambda: NOW,
        sleep=lambda _seconds: None,
    )
    scheduler.enqueue_backfill(datasets)

    scheduler.run_once()
    assert len(downloads) == 10
    assert downloads == sorted(downloads)
    scheduler.run_once()
    assert len(downloads) == 12
    assert downloads == sorted(downloads)


def test_startup_planning_failure_does_not_prevent_live_scheduler(monkeypatch, caplog):
    from src import main

    monkeypatch.setenv("GDELT_S3_BUCKET", "test-bucket")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    scheduler = Mock()
    with patch("src.main.S3Storage", return_value=Mock()), patch(
        "src.main.DatasetScheduler", return_value=scheduler
    ), patch(
        "src.main.plan_backfill", side_effect=RuntimeError("manifest unavailable")
    ) as planner:
        assert main.initialize_scheduler() is scheduler

    planner.assert_called_once()
    assert "continuing live ingestion" in caplog.text


def test_startup_uses_configurable_backfill_lookback(monkeypatch):
    from src import main

    monkeypatch.setenv("GDELT_S3_BUCKET", "test-bucket")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("GDELT_BACKFILL_LOOKBACK_HOURS", "36")
    storage = Mock()
    scheduler = Mock()
    with patch("src.main.S3Storage", return_value=storage), patch(
        "src.main.DatasetScheduler", return_value=scheduler
    ), patch("src.main.plan_backfill", return_value=[]) as planner:
        assert main.initialize_scheduler() is scheduler

    planner.assert_called_once_with(storage, lookback=timedelta(hours=36))
    scheduler.enqueue_backfill.assert_called_once_with([])
